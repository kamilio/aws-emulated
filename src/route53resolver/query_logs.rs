use super::*;
pub(super) async fn create(
    store: &Store,
    ctx: &Context,
    input: &Value,
    services: Option<&Discovery>,
) -> Result<Value, Error> {
    let name = required(input, "Name")?;
    if name.len() > 64
        || name.bytes().all(|b| b.is_ascii_digit())
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_ ".contains(&b))
    {
        return Err(invalid("Invalid query logging configuration Name"));
    }
    required(input, "CreatorRequestId")?;
    let destination = required(input, "DestinationArn")?;
    let parts: Vec<_> = destination.splitn(6, ':').collect();
    if parts.len() != 6 || parts[0] != "arn" || destination.len() > 600 {
        return Err(invalid("Invalid DestinationArn"));
    }
    if parts[1] != ctx.partition() {
        return Err(invalid("Invalid DestinationArn partition"));
    }
    let resource = match parts[2] {
        "logs" => {
            if parts[3] != ctx.region || parts[4] != ctx.account {
                return Err(invalid(
                    "DestinationArn must identify a CloudWatch Logs group in this account and region",
                ));
            }
            let group = parts[5]
                .strip_prefix("log-group:")
                .ok_or_else(|| invalid("DestinationArn must identify a CloudWatch Logs group"))?;
            let group = group.strip_suffix(":*").unwrap_or(group);
            if group.is_empty()
                || group.len() > 512
                || !group
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_/#".contains(&b))
            {
                return Err(invalid("Invalid destination log group name"));
            }
            group
        }
        "s3" => {
            if !parts[3].is_empty()
                || !parts[4].is_empty()
                || parts[5].is_empty()
                || parts[5].contains(['/', ':'])
            {
                return Err(invalid("DestinationArn must identify an S3 bucket"));
            }
            parts[5]
        }
        "firehose" => {
            if parts[3] != ctx.region || parts[4] != ctx.account {
                return Err(invalid(
                    "DestinationArn must identify a Firehose stream in this account and region",
                ));
            }
            let stream = parts[5].strip_prefix("deliverystream/").ok_or_else(|| {
                invalid("DestinationArn must identify a Firehose delivery stream")
            })?;
            if stream.is_empty()
                || stream.len() > 64
                || !stream
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            {
                return Err(invalid("Invalid destination delivery stream name"));
            }
            stream
        }
        "kinesis" => return Err(Error::unsupported("Kinesis query log destinations")),
        _ => return Err(invalid("Unsupported DestinationArn service")),
    };
    let parsed_tags = tags(input.get("Tags"), "InvalidParameterException")?;
    let request = selected(input, &["Name", "DestinationArn"]);

    let remote = match parts[2] {
        "logs" => !cfg!(feature = "logs"),
        "s3" => !cfg!(feature = "s3"),
        "firehose" => !cfg!(feature = "firehose"),
        _ => unreachable!(),
    };
    if remote {
        {
            let db = store.lock()?;
            if let Some(doc) = replay(&db, ctx, "resolver-query-log-config", input, &request)? {
                return Ok(json!({"ResolverQueryLogConfig":doc}));
            }
        }
        let services = services.ok_or_else(|| {
            Error::unsupported("Query log destination requires service discovery")
        })?;
        match parts[2] {
            "logs" => {
                let groups = services
                    .json(
                        ctx,
                        "logs",
                        "Logs_20140328.DescribeLogGroups",
                        &json!({"logGroupNamePrefix":resource,"limit":1}),
                    )
                    .await?;
                if groups["logGroups"][0]["logGroupName"] != resource {
                    return Err(missing());
                }
            }
            "s3" => {
                services
                    .s3_bucket(ctx, resource)
                    .await
                    .map_err(|e| match e.status.as_u16() {
                        404 => missing(),
                        403 => Error::new("AccessDeniedException", e.message),
                        _ => e,
                    })?
            }
            "firehose" => {
                let stream = services
                    .json(
                        ctx,
                        "firehose",
                        "Firehose_20150804.DescribeDeliveryStream",
                        &json!({"DeliveryStreamName":resource}),
                    )
                    .await?;
                if stream["DeliveryStreamDescription"]["DeliveryStreamType"] != "DirectPut" {
                    return Err(invalid(
                        "Resolver query logging requires a DirectPut delivery stream",
                    ));
                }
            }
            _ => unreachable!(),
        }
    }
    let mut guard = store.lock()?;
    let tx = guard.transaction()?;
    let db = &tx;
    if let Some(doc) = replay(db, ctx, "resolver-query-log-config", input, &request)? {
        return Ok(json!({"ResolverQueryLogConfig":doc}));
    }
    if !remote {
        match parts[2] {
            "logs" => {
                if !cfg!(feature = "logs") {
                    return Err(Error::unsupported(
                        "Resolver query logging requires local CloudWatch Logs",
                    ));
                }
                if !db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM logs_groups WHERE account=?1 AND region=?2 AND name=?3)",
                        params![ctx.account, ctx.region, resource], |row| row.get::<_,bool>(0),
                    )? {
                        return Err(missing());
                    }
            }
            "s3" => {
                #[cfg(feature = "s3")]
                crate::s3::destination_bucket(db, ctx, resource).map_err(|e| {
                    match e.code.as_str() {
                        "NoSuchBucket" => missing(),
                        "AccessDenied" => Error::new("AccessDeniedException", e.message),
                        _ => e,
                    }
                })?;
                #[cfg(not(feature = "s3"))]
                return Err(Error::unsupported(
                    "Resolver query logging requires local S3",
                ));
            }
            "firehose" => {
                #[cfg(feature = "firehose")]
                {
                    let stream = crate::firehose::dispatch(
                        db,
                        ctx,
                        "DescribeDeliveryStream",
                        &json!({"DeliveryStreamName":resource}),
                    )?;
                    if stream["DeliveryStreamDescription"]["DeliveryStreamType"] != "DirectPut" {
                        return Err(invalid(
                            "Resolver query logging requires a DirectPut delivery stream",
                        ));
                    }
                }
                #[cfg(not(feature = "firehose"))]
                return Err(Error::unsupported(
                    "Resolver query logging requires local Firehose",
                ));
            }
            _ => unreachable!(),
        }
    }
    let id = id("rqlc");
    let doc = json!({"Id":id,"Arn":arn(ctx,"resolver-query-log-config",&id),
                "Name":name,"DestinationArn":destination,"CreatorRequestId":input["CreatorRequestId"],
                "OwnerId":ctx.account,"Status":"CREATED","ShareStatus":"NOT_SHARED",
                "AssociationCount":0,"CreationTime":now()});
    insert(
        db,
        ctx,
        "resolver-query-log-config",
        &id,
        &doc,
        &parsed_tags,
        input,
        &request,
    )?;

    if remote {
        db.execute("UPDATE resolver_resources SET network_owner='remote' WHERE account=?1 AND region=?2 AND kind='resolver-query-log-config' AND id=?3",params![ctx.account,ctx.region,id])?;
    }
    tx.commit()?;
    Ok(json!({"ResolverQueryLogConfig":doc}))
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "DeleteResolverQueryLogConfig" => {
            let id = required(input, "ResolverQueryLogConfigId")?;
            let mut doc = load(db, ctx, "resolver-query-log-config", id)?;
            if rows(db, ctx, "query-log-config-association")?
                .iter()
                .any(|v| v["ResolverQueryLogConfigId"] == id)
            {
                return Err(Error::new(
                    "InvalidRequestException",
                    "Disassociate every VPC before deleting the query logging configuration",
                ));
            }
            remove(db, ctx, "resolver-query-log-config", id)?;
            doc["Status"] = json!("DELETING");
            Ok(json!({"ResolverQueryLogConfig":doc}))
        }
        "GetResolverQueryLogConfig" => Ok(json!({"ResolverQueryLogConfig":
            load(db,ctx,"resolver-query-log-config",required(input,"ResolverQueryLogConfigId")?)?})),
        "GetResolverQueryLogConfigAssociation" => Ok(json!({"ResolverQueryLogConfigAssociation":
            load(db,ctx,"query-log-config-association",required(input,"ResolverQueryLogConfigAssociationId")?)?})),
        "AssociateResolverQueryLogConfig" | "DisassociateResolverQueryLogConfig" => {
            let config_id = required(input, "ResolverQueryLogConfigId")?;
            let resource = required(input, "ResourceId")?;
            let mut config = load(db, ctx, "resolver-query-log-config", config_id)?;
            let associations = rows(db, ctx, "query-log-config-association")?;
            let doc = if action == "AssociateResolverQueryLogConfig" {
                if associations.iter().any(|v| v["ResourceId"] == resource) {
                    return Err(Error::new(
                        "ResourceExistsException",
                        "The VPC is already associated with a query logging configuration",
                    ));
                }
                let id = id("rqlca");
                let doc = json!({"Id":id,"ResolverQueryLogConfigId":config_id,"ResourceId":resource,
                    "Status":"ACTIVE","Error":"NONE","ErrorMessage":"","CreationTime":now()});
                insert(
                    db,
                    ctx,
                    "query-log-config-association",
                    &id,
                    &doc,
                    &json!({}),
                    &json!({}),
                    &json!({}),
                )?;
                config["AssociationCount"] = json!(
                    associations
                        .iter()
                        .filter(|v| v["ResolverQueryLogConfigId"] == config_id)
                        .count()
                        + 1
                );
                doc
            } else {
                let mut doc = associations
                    .iter()
                    .find(|v| {
                        v["ResolverQueryLogConfigId"] == config_id && v["ResourceId"] == resource
                    })
                    .cloned()
                    .ok_or_else(missing)?;
                remove(
                    db,
                    ctx,
                    "query-log-config-association",
                    required(&doc, "Id")?,
                )?;
                config["AssociationCount"] = json!(
                    associations
                        .iter()
                        .filter(|v| v["ResolverQueryLogConfigId"] == config_id)
                        .count()
                        - 1
                );
                doc["Status"] = json!("DELETING");
                doc
            };
            save(db, ctx, "resolver-query-log-config", config_id, &config)?;
            Ok(json!({"ResolverQueryLogConfigAssociation":doc}))
        }
        "ListResolverQueryLogConfigs" | "ListResolverQueryLogConfigAssociations" => {
            let (kind, member) = if action == "ListResolverQueryLogConfigs" {
                ("resolver-query-log-config", "ResolverQueryLogConfigs")
            } else {
                (
                    "query-log-config-association",
                    "ResolverQueryLogConfigAssociations",
                )
            };
            let fields: &[&str] = if action == "ListResolverQueryLogConfigs" {
                &[
                    "Arn",
                    "AssociationCount",
                    "CreationTime",
                    "CreatorRequestId",
                    "DestinationArn",
                    "Id",
                    "Name",
                    "OwnerId",
                    "ShareStatus",
                    "Status",
                ]
            } else {
                &[
                    "CreationTime",
                    "Error",
                    "Id",
                    "ResolverQueryLogConfigId",
                    "ResourceId",
                    "Status",
                ]
            };
            let sort = input.get("SortBy").map_or("Id", |_| text(input, "SortBy"));
            if !fields.contains(&sort)
                || input
                    .get("SortOrder")
                    .is_some_and(|v| v != "ASCENDING" && v != "DESCENDING")
            {
                return Err(invalid("Invalid query logging sort field or order"));
            }
            let mut values = rows(db, ctx, kind)?;
            let total = values.len();
            if let Some(filters) = input.get("Filters") {
                for filter in filters
                    .as_array()
                    .ok_or_else(|| invalid("Filters must be a list"))?
                {
                    let name = required(filter, "Name")?
                        .replace('_', "")
                        .to_ascii_lowercase();
                    let field = fields
                        .iter()
                        .copied()
                        .find(|field| field.eq_ignore_ascii_case(&name))
                        .ok_or_else(|| invalid("Unsupported query log filter"))?;
                    let accepted = filter["Values"]
                        .as_array()
                        .filter(|v| !v.is_empty() && v.iter().all(Value::is_string))
                        .ok_or_else(|| invalid("Filter Values must contain strings"))?;
                    values.retain(|v| {
                        accepted.iter().any(|a| {
                            &v[field] == a
                                || field == "AssociationCount" && v[field].to_string() == *a
                        })
                    });
                }
            }
            let count = values.len();
            let mut result = page(db, ctx, action, input, member, sort, values)?;
            result["TotalCount"] = json!(total);
            result["TotalFilteredCount"] = json!(count);
            Ok(result)
        }
        _ => Err(Error::unsupported(action)),
    }
}

use super::*;

fn field<'a>(input: &'a Value, key: &str, max: usize) -> Result<&'a str, Error> {
    input[key]
        .as_str()
        .filter(|value| !value.trim().is_empty() && value.chars().count() <= max)
        .ok_or_else(|| Error::new("ValidationException", format!("Invalid {key}")))
}

// Route 53 Developer Guide, DNSLimitations: first-generation Outposts
// share the same instance families and sizes for resolvers and endpoints.
pub(super) fn supported_instance_type(value: &str) -> bool {
    matches!(
        value.split_once('.'),
        Some((
            "c5" | "c5d" | "m5" | "m5d" | "r5" | "r5d",
            "large" | "xlarge" | "2xlarge" | "4xlarge"
        ))
    )
}

fn validate_arn(ctx: &Context, arn: &str) -> Result<(), Error> {
    if !ctx.owns_outpost_arn(arn) {
        return Err(Error::new(
            "ValidationException",
            "OutpostArn must identify an Outpost in this account and region",
        ));
    }
    Ok(())
}

pub(super) fn has_resource(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    arn: &str,
) -> Result<bool, Error> {
    Ok(db
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM resolver_resources
        WHERE account=?1 AND region=?2 AND kind=?3 AND json_extract(document,'$.OutpostArn')=?4)",
        )?
        .query_row(params![ctx.account, ctx.region, kind, arn], |r| r.get(0))?)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    const KIND: &str = "outpost-resolver";
    if matches!(action, "CreateOutpostResolver" | "UpdateOutpostResolver") {
        if action == "CreateOutpostResolver" || input.get("Name").is_some() {
            field(input, "Name", 255)?;
        }
        if (action == "CreateOutpostResolver" || input.get("PreferredInstanceType").is_some())
            && !supported_instance_type(field(input, "PreferredInstanceType", 255)?)
        {
            return Err(Error::new(
                "ValidationException",
                "Unsupported Outpost instance type",
            ));
        }
        if input["InstanceCount"].as_u64().is_some_and(|n| n > 6) {
            return Err(Error::new(
                "ServiceQuotaExceededException",
                "At most six instances per Outpost Resolver",
            ));
        }
        if input
            .get("InstanceCount")
            .is_some_and(|v| v.as_i64().is_none_or(|count| count < 4))
        {
            return Err(Error::new(
                "ValidationException",
                "InstanceCount must be at least 4",
            ));
        }
    }
    match action {
        "CreateOutpostResolver" => {
            field(input, "CreatorRequestId", 255)?;
            let outpost = field(input, "OutpostArn", 255)?;
            validate_arn(ctx, outpost)?;
            let parsed_tags = tags(input.get("Tags"), "ValidationException")?;
            let mut request = selected(input, &["Name", "PreferredInstanceType", "OutpostArn"]);
            request["InstanceCount"] = input.get("InstanceCount").cloned().unwrap_or(json!(4));
            request["Tags"] = parsed_tags.clone();
            if let Some(doc) = replay(db, ctx, KIND, input, &request).map_err(|error| {
                if error.code == "ResourceExistsException" {
                    Error::new("ValidationException", error.message)
                } else {
                    error
                }
            })? {
                return Ok(json!({"OutpostResolver":doc}));
            }
            if has_resource(db, ctx, KIND, outpost)? {
                return Err(Error::new(
                    "ValidationException",
                    "An Outpost can have only one Resolver",
                ));
            }
            let id = id("rslvr-outpost");
            let time = now();
            let mut doc = selected(
                &request,
                &[
                    "Name",
                    "PreferredInstanceType",
                    "OutpostArn",
                    "InstanceCount",
                ],
            );
            doc["Id"] = json!(id);
            doc["Arn"] = json!(arn(ctx, KIND, &id));
            doc["CreatorRequestId"] = input["CreatorRequestId"].clone();
            doc["CreationTime"] = json!(time);
            doc["ModificationTime"] = json!(time);
            doc["Status"] = json!("OPERATIONAL");
            insert(db, ctx, KIND, &id, &doc, &parsed_tags, input, &request)?;
            Ok(json!({"OutpostResolver":doc}))
        }
        "GetOutpostResolver" | "DeleteOutpostResolver" | "UpdateOutpostResolver" => {
            let id = field(input, "Id", 64)?;
            let mut doc = load(db, ctx, KIND, id)?;
            if action == "DeleteOutpostResolver" {
                if has_resource(db, ctx, "resolver-endpoint", text(&doc, "OutpostArn"))? {
                    return Err(Error::new(
                        "ConflictException",
                        "Delete the Resolver endpoints on this Outpost first",
                    ));
                }
                remove(db, ctx, KIND, id)?;
                doc["Status"] = json!("DELETING");
                doc["ModificationTime"] = json!(now());
            } else if action == "UpdateOutpostResolver" {
                for key in ["Name", "PreferredInstanceType", "InstanceCount"] {
                    if let Some(value) = input.get(key) {
                        doc[key] = value.clone();
                    }
                }
                doc["ModificationTime"] = json!(now());
                save(db, ctx, KIND, id, &doc)?;
            }
            Ok(json!({"OutpostResolver":doc}))
        }
        "ListOutpostResolvers" => {
            let mut values = rows(db, ctx, KIND)?;
            if input.get("OutpostArn").is_some() {
                let outpost = field(input, "OutpostArn", 255)?;
                validate_arn(ctx, outpost)?;
                values.retain(|doc| doc["OutpostArn"] == outpost);
            }
            page(db, ctx, action, input, "OutpostResolvers", "Id", values).map_err(|error| {
                if error.code == "InvalidParameterException"
                    || error.code == "InvalidNextTokenException"
                {
                    Error::new("ValidationException", error.message)
                } else {
                    error
                }
            })
        }
        _ => Err(Error::unsupported(action)),
    }
}

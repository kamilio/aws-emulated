use super::*;

pub(super) fn handles(action: &str) -> bool {
    matches!(
        action,
        "CreatePlacementGroup" | "DeletePlacementGroup" | "DescribePlacementGroups"
    )
}

fn by_name(db: &Connection, ctx: &Context, name: &str) -> Result<Value, Error> {
    let document: Option<String> = db.query_row(
        "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='placement-group' AND json_extract(document,'$.groupName')=?3 LIMIT 1",
        params![ctx.account, ctx.region, name], |row| row.get(0),
    ).optional()?;
    Ok(serde_json::from_str(
        &document.ok_or_else(|| missing("placement-group", name))?,
    )?)
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreatePlacementGroup" => {
            let name = required(input, "GroupName")?;
            if name.len() > 255 || !name.is_ascii() {
                return Err(invalid(
                    "GroupName must contain at most 255 ASCII characters",
                ));
            }
            let strategy = required(input, "Strategy")?;
            if !matches!(
                strategy,
                "cluster" | "spread" | "partition" | "precision-time"
            ) {
                return Err(invalid("Invalid placement strategy"));
            }
            if input.get("LinkedGroupId").is_some()
                || input
                    .as_object()
                    .into_iter()
                    .flatten()
                    .any(|(key, _)| key.starts_with("Operator."))
            {
                return Err(Error::unsupported("Reserved placement group parameters"));
            }
            let partition = input["PartitionCount"]
                .as_str()
                .map(|count| {
                    count
                        .parse::<u8>()
                        .map_err(|_| invalid("PartitionCount must be between 1 and 7"))
                })
                .transpose()?;
            if partition.is_some_and(|count| !(1..=7).contains(&count)) {
                return Err(invalid("PartitionCount must be between 1 and 7"));
            }
            if partition.is_some() && strategy != "partition" {
                return Err(invalid("PartitionCount requires the partition strategy"));
            }
            if let Some(level) = input["SpreadLevel"].as_str() {
                if strategy != "spread" || !matches!(level, "rack" | "host") {
                    return Err(invalid(
                        "SpreadLevel requires spread strategy and must be rack or host",
                    ));
                }
            }
            let parent = input["ParentGroupId"].as_str();
            if let Some(id) = parent {
                if strategy != "cluster" {
                    return Err(invalid("ParentGroupId requires the cluster strategy"));
                }
                load(db, ctx, "placement-group", id)?;
            }
            for spec in indexed(input, "TagSpecification") {
                if text(&spec, "ResourceType") != "placement-group" {
                    return Err(invalid("TagSpecifications must target placement-group"));
                }
            }
            let group_tags = tags(input, "placement-group")?;
            match by_name(db, ctx, name) {
                Ok(_) => {
                    return Err(Error::new(
                        "InvalidPlacementGroup.Duplicate",
                        "A placement group with that name already exists",
                    ));
                }
                Err(error) if error.code == "InvalidPlacementGroup.Unknown" => {}
                Err(error) => return Err(error),
            }
            let id = new_id("pg");
            let mut group = json!({"groupName":name,"groupId":id,"groupArn":format!("arn:{}:ec2:{}:{}:placement-group/{}",ctx.partition(),ctx.region,ctx.account,id),"state":"available","strategy":strategy,"tagSet":group_tags});
            if strategy == "partition" {
                group["partitionCount"] = json!(partition.unwrap_or(2));
            }
            if strategy == "spread" {
                group["spreadLevel"] = json!(input["SpreadLevel"].as_str().unwrap_or("rack"));
            }
            if let Some(parent) = parent {
                group["parentGroupId"] = json!(parent);
            }
            save(db, ctx, "placement-group", &id, &group)?;
            Ok(json!({"placementGroup":group}))
        }
        "DescribePlacementGroups" => {
            for filter in indexed(input, "Filter") {
                let name = required(&filter, "Name")?;
                if !matches!(
                    name,
                    "group-name" | "group-arn" | "spread-level" | "state" | "strategy" | "tag-key"
                ) && !name.starts_with("tag:")
                {
                    return Err(invalid("Unsupported placement group filter"));
                }
            }
            let names = values(input, "GroupName");
            for name in &names {
                by_name(db, ctx, name)?;
            }
            let mut groups = selected(db, ctx, "placement-group", "GroupId", input)?;
            let mut seen = std::collections::BTreeSet::new();
            groups.retain(|group| {
                (names.is_empty() || names.iter().any(|name| group["groupName"] == *name))
                    && seen.insert(text(group, "groupId").to_owned())
            });
            Ok(json!({"placementGroupSet":groups}))
        }
        "DeletePlacementGroup" => {
            let name = required(input, "GroupName")?;
            let group = by_name(db, ctx, name)?;
            let id = text(&group, "groupId");
            let used: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND ((kind='instance' AND COALESCE(json_extract(document,'$.instanceState.name'),'')!='terminated' AND (json_extract(document,'$.placement.groupName')=?3 OR json_extract(document,'$.placement.groupId')=?4)) OR (kind='placement-group' AND json_extract(document,'$.parentGroupId')=?4)))",
                params![ctx.account,ctx.region,name,id], |row| row.get(0),
            )?;
            if used {
                return Err(Error::new(
                    "InvalidPlacementGroup.InUse",
                    "The placement group has instances or child placement groups",
                ));
            }
            remove(db, ctx, "placement-group", id)?;
            Ok(json!({"return":true}))
        }
        _ => Err(Error::unsupported(action)),
    }
}

//! Configuration findings derived from persisted standalone DB instances.
use super::*;

const REFERENCE: &str = "https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USERRecommendationsManage.RecommendationReference.html";

fn reconcile(db: &Connection, ctx: &Context) -> Result<Vec<Value>, Error> {
    let instances = list(db, ctx, "db")?;
    let mut findings = list(db, ctx, "recommendation")?;
    let mut unseen = BTreeMap::new();
    for (index, finding) in findings.iter().enumerate() {
        let resource = required(&finding["Local"], "ResourceId")?;
        unseen.insert(
            (resource.to_owned(), required(finding, "TypeId")?.to_owned()),
            index,
        );
    }
    let now = chrono::Utc::now().to_rfc3339();
    for instance in instances.iter().filter(|instance| {
        instance.get("DBClusterIdentifier").is_none() && instance["DBInstanceStatus"] != "deleting"
    }) {
        for (kind, affected, parameter, value, detection, recommendation, reason) in [
            (
                "backup-retention",
                instance["BackupRetentionPeriod"] == 0,
                "BackupRetentionPeriod",
                "7",
                "Automated backups are turned off",
                "Turn on automated backups with a retention period of up to 14 days.",
                "Automated backups enable point-in-time recovery of your DB instance.",
            ),
            (
                "single-az",
                instance["MultiAZ"] == false,
                "MultiAZ",
                "true",
                "DB instances not using Multi-AZ deployment",
                "Set up Multi-AZ for the impacted DB instances.",
                "Multi-AZ deployments enhance the availability and durability of the DB instance.",
            ),
        ] {
            let key = (
                required(instance, "DbiResourceId")?.to_owned(),
                kind.to_owned(),
            );
            let existing = unseen.remove(&key);
            let index = match existing {
                Some(index) => index,
                None if !affected => continue,
                None => {
                    let id = uuid::Uuid::new_v4().to_string();
                    findings.push(json!({
                        "RecommendationId":id,"TypeId":kind,"Severity":"medium",
                        "ResourceArn":instance["DBInstanceArn"],"Status":"active",
                        "CreatedTime":now,"UpdatedTime":now,"Detection":detection,
                        "Recommendation":recommendation,"Description":detection,"Reason":reason,
                        "Category":"reliability","Source":"RDS",
                        "TypeDetection":detection,"TypeRecommendation":recommendation,
                        "Links":[{"Text":"Amazon RDS recommendation reference","Url":REFERENCE}],
                        "RecommendedActions":[{"ActionId":uuid::Uuid::new_v4().to_string(),
                            "Title":recommendation,"Description":reason,"Operation":"ModifyDBInstance",
                            "Parameters":[{"Key":"DBInstanceIdentifier","Value":instance["DBInstanceIdentifier"]},
                                {"Key":parameter,"Value":value}],
                            "ApplyModes":["immediately","next-maintainance-window"],"Status":"ready"}],
                        "Local":{"ResourceId":instance["DbiResourceId"]}
                    }));
                    findings.len() - 1
                }
            };
            let finding = &mut findings[index];
            // Preserve pending and dismissed findings until the resource changes.
            if existing.is_some()
                && finding["ResourceArn"] == instance["DBInstanceArn"]
                && (finding["Status"] == "resolved") != affected
            {
                continue;
            }
            finding["ResourceArn"] = instance["DBInstanceArn"].clone();
            finding["RecommendedActions"][0]["Parameters"][0]["Value"] =
                instance["DBInstanceIdentifier"].clone();
            if !affected {
                finding["Status"] = json!("resolved");
                finding["RecommendedActions"][0]["Status"] = json!("resolved");
            } else if finding["Status"] == "resolved" {
                finding["Status"] = json!("active");
                finding["RecommendedActions"][0]["Status"] = json!("ready");
            }
            finding["UpdatedTime"] = json!(now);
            save(
                db,
                ctx,
                "recommendation",
                required(finding, "RecommendationId")?,
                finding,
            )?;
        }
    }
    // Retain history after resource deletion, without keeping an actionable finding.
    for index in unseen.into_values() {
        let finding = &mut findings[index];
        if finding["Status"] != "resolved" {
            finding["Status"] = json!("resolved");
            finding["UpdatedTime"] = json!(now);
            finding["RecommendedActions"][0]["Status"] = json!("resolved");
            save(
                db,
                ctx,
                "recommendation",
                required(finding, "RecommendationId")?,
                finding,
            )?;
        }
    }
    findings.sort_by(|a, b| {
        a["RecommendationId"]
            .as_str()
            .cmp(&b["RecommendationId"].as_str())
    });
    Ok(findings)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if text(input, "Locale").is_some_and(|locale| !matches!(locale, "en" | "en_UK")) {
        return Err(invalid(
            "Recommendation translations are not supported; use en or en_UK",
        ));
    }
    let mut findings = reconcile(db, ctx)?;
    if action == "ModifyDBRecommendation" {
        let id = required(input, "RecommendationId")?;
        let finding = findings
            .iter_mut()
            .find(|finding| finding["RecommendationId"] == id)
            .ok_or_else(|| invalid("RecommendationId does not exist"))?;
        let previous = finding.clone();
        if let Some(status) = text(input, "Status") {
            if !matches!(status, "active" | "dismissed") {
                return Err(invalid("Status must be active or dismissed"));
            }
            if finding["Status"] == "resolved" {
                return Err(invalid("Resolved recommendations cannot be modified"));
            }
            finding["Status"] = json!(status);
        }
        let updates = members(input, "RecommendedActionUpdates")?;
        if !updates.is_empty() && text(input, "Status").is_some() {
            return Err(invalid("Specify either Status or RecommendedActionUpdates"));
        }
        let mut ids = BTreeSet::new();
        for update in updates.into_values() {
            let id = required(&update, "ActionId")?;
            let status = required(&update, "Status")?;
            if !matches!(status, "applied" | "scheduled") {
                return Err(invalid(
                    "Recommended action Status must be applied or scheduled",
                ));
            }
            if !ids.insert(id.to_owned()) {
                return Err(invalid("Duplicate ActionId"));
            }
            if finding["Status"] == "resolved" || finding["Status"] == "dismissed" {
                return Err(invalid(
                    "Only active or pending recommendation actions can be updated",
                ));
            }
            let recommended = finding["RecommendedActions"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|recommended| recommended["ActionId"] == id)
                .ok_or_else(|| invalid("ActionId does not exist for this recommendation"))?;
            recommended["Status"] = json!(status);
            // This API records action progress; ModifyDBInstance changes the resource.
            finding["Status"] = json!("pending");
        }
        if *finding != previous {
            finding["UpdatedTime"] = json!(chrono::Utc::now().to_rfc3339());
            save(
                db,
                ctx,
                "recommendation",
                required(finding, "RecommendationId")?,
                finding,
            )?;
        }
        return Ok(json!({"DBRecommendation":public(finding.clone())}));
    }
    let after = input
        .get("LastUpdatedAfter")
        .map(backups::time)
        .transpose()?;
    let before = input
        .get("LastUpdatedBefore")
        .map(backups::time)
        .transpose()?;
    if after
        .zip(before)
        .is_some_and(|(after, before)| after > before)
    {
        return Err(invalid(
            "LastUpdatedAfter must not be later than LastUpdatedBefore",
        ));
    }
    for filter in members(input, "Filters")?.into_values() {
        let name = required(&filter, "Name")?;
        let key = match name {
            "recommendation-id" => "RecommendationId",
            "status" => "Status",
            "severity" => "Severity",
            "type-id" => "TypeId",
            "dbi-resource-id" => "ResourceId",
            "cluster-resource-id" | "pg-arn" | "cluster-pg-arn" => "",
            _ => return Err(invalid(format!("Unsupported filter: {name}"))),
        };
        let values = members(&filter, "Values")?
            .into_values()
            .map(|value| required(&value, "Value").map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()?;
        if values.is_empty() {
            return Err(invalid("Filter Values cannot be empty"));
        }
        if values.iter().any(|value| {
            (name == "status"
                && !matches!(
                    value.as_str(),
                    "active" | "pending" | "resolved" | "dismissed"
                ))
                || (name == "severity"
                    && !matches!(value.as_str(), "high" | "medium" | "low" | "informational"))
        }) {
            return Err(invalid(format!("Invalid {name} filter value")));
        }
        findings.retain(|finding| {
            let actual = if name == "dbi-resource-id" {
                &finding["Local"][key]
            } else {
                &finding[key]
            };
            values
                .iter()
                .any(|value| actual.as_str() == Some(value.as_str()))
        });
    }
    if after.is_some() || before.is_some() {
        findings.retain(|finding| {
            backups::time(&finding["UpdatedTime"]).is_ok_and(|updated| {
                after.is_none_or(|after| updated > after)
                    && before.is_none_or(|before| updated < before)
            })
        });
    }
    page(
        ctx,
        action,
        input,
        "DBRecommendations",
        findings.into_iter().map(public).collect(),
    )
}

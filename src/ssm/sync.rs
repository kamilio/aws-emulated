use super::*;

fn bad(message: impl Into<String>) -> Error {
    Error::new("ResourceDataSyncInvalidConfigurationException", message)
}

fn string(value: &Value, maximum: usize) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.chars().count() <= maximum)
        .ok_or_else(|| bad("Invalid string length or value"))
}

fn sync_type(input: &Value) -> Result<&str, Error> {
    match input.get("SyncType") {
        None => Ok("SyncToDestination"),
        Some(value) => match value.as_str() {
            Some(kind @ ("SyncToDestination" | "SyncFromSource")) => Ok(kind),
            _ => Err(bad("SyncType must be SyncToDestination or SyncFromSource")),
        },
    }
}

fn source(value: &Value) -> Result<Value, Error> {
    let kind = string(&value["SourceType"], 64)?;
    if !matches!(kind, "AwsOrganizations" | "SingleAccountMultiRegions") {
        return Err(bad("Invalid SourceType"));
    }
    let regions = value["SourceRegions"]
        .as_array()
        .filter(|regions| !regions.is_empty())
        .ok_or_else(|| bad("SourceRegions must contain at least one region"))?;
    for region in regions {
        string(region, 64)?;
    }
    for key in ["IncludeFutureRegions", "EnableAllOpsDataSources"] {
        if value.get(key).is_some_and(|v| !v.is_boolean()) {
            return Err(bad(format!("{key} must be boolean")));
        }
    }
    if kind == "AwsOrganizations" {
        let organization = &value["AwsOrganizationsSource"];
        match string(&organization["OrganizationSourceType"], 64)? {
            "OrganizationalUnits" => {
                let units = organization["OrganizationalUnits"]
                    .as_array()
                    .filter(|units| !units.is_empty() && units.len() <= 1000)
                    .ok_or_else(|| bad("OrganizationalUnits must contain 1 to 1000 units"))?;
                for unit in units {
                    string(&unit["OrganizationalUnitId"], 128)?;
                }
            }
            "EntireOrganization" => {
                if organization.get("OrganizationalUnits").is_some() {
                    return Err(bad("EntireOrganization cannot specify OrganizationalUnits"));
                }
            }
            _ => return Err(bad("Invalid OrganizationSourceType")),
        }
    } else if value.get("AwsOrganizationsSource").is_some() {
        return Err(bad(
            "AwsOrganizationsSource requires SourceType AwsOrganizations",
        ));
    }
    Ok(value.clone())
}

fn destination(value: &Value) -> Result<Value, Error> {
    string(&value["BucketName"], 2048)?;
    string(&value["Region"], 64)?;
    if value["SyncFormat"] != "JsonSerDe" {
        return Err(bad("SyncFormat must be JsonSerDe"));
    }
    if let Some(prefix) = value.get("Prefix") {
        string(prefix, 256)?;
    }
    if let Some(key) = value.get("AWSKMSKeyARN") {
        if !string(key, 512)?.starts_with("arn:") {
            return Err(bad("Invalid AWSKMSKeyARN"));
        }
    }
    if let Some(sharing) = value.get("DestinationDataSharing") {
        if sharing["DestinationDataSharingType"] != "Organization" {
            return Err(bad("DestinationDataSharingType must be Organization"));
        }
    }
    Ok(value.clone())
}

// Local Explorer collects on demand. The timestamp update and summary query
// share one transaction, so a rejected query never reports a successful sync.
pub(super) fn ops_regions(
    db: &Connection,
    ctx: &Context,
    input: &Value,
) -> Result<Vec<String>, Error> {
    let Some(name) = input.get("SyncName") else {
        return Ok(vec![ctx.region.clone()]);
    };
    let name = string(name, 64)?;
    let source: String = db
        .query_row(
            "UPDATE ssm_syncs SET document=json_remove(json_set(document,
         '$.LastStatus','Successful','$.LastSyncTime',?4,'$.LastSuccessfulSyncTime',?4),
         '$.LastSyncStatusMessage','$.SyncSource.State')
         WHERE account=?1 AND region=?2 AND name=?3 AND kind='SyncFromSource'
         RETURNING json_extract(document,'$.SyncSource')",
            params![ctx.account, ctx.region, name, now()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| {
            Error::new(
                "ResourceDataSyncNotFoundException",
                "Explorer sync does not exist",
            )
        })?;
    let mut source: Value = serde_json::from_str(&source)?;
    if source["SourceType"] != "SingleAccountMultiRegions" {
        return Err(Error::unsupported("Explorer organization sources"));
    }
    let regions: BTreeSet<String> = serde_json::from_value(source["SourceRegions"].take())?;
    Ok(regions.into_iter().collect())
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let kind = sync_type(input)?;
    if action == "ListResourceDataSync" {
        let mut statement = db.prepare(
            "SELECT document FROM ssm_syncs WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY name",
        )?;
        let rows = statement
            .query_map(params![ctx.account, ctx.region, kind], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let documents = rows
            .iter()
            .map(|row| serde_json::from_str(row))
            .collect::<Result<Vec<Value>, _>>()?;
        let mut result = super::page(ctx, action, input, documents, 50).map_err(|e| {
            if e.code == "ValidationException" {
                bad(e.message)
            } else {
                e
            }
        })?;
        result["ResourceDataSyncItems"] = result
            .as_object_mut()
            .expect("page")
            .remove("Parameters")
            .expect("items");
        return Ok(result);
    }
    let name = string(&input["SyncName"], 64)?;
    let existing: Option<String> = db
        .query_row(
            "SELECT document FROM ssm_syncs WHERE account=?1 AND region=?2 AND name=?3 AND kind=?4",
            params![ctx.account, ctx.region, name, kind],
            |r| r.get(0),
        )
        .optional()?;
    let now = now();
    let mut document = match action {
        "CreateResourceDataSync" => {
            if existing.is_some() {
                return Err(Error::new(
                    "ResourceDataSyncAlreadyExistsException",
                    "Resource data sync already exists",
                ));
            }
            // Explorer and Inventory have separate default quotas.
            let count: i64 = db.query_row(
                "SELECT count(*) FROM ssm_syncs WHERE account=?1 AND region=?2 AND kind=?3",
                params![ctx.account, ctx.region, kind],
                |r| r.get(0),
            )?;
            if count >= 5 {
                return Err(Error::new(
                    "ResourceDataSyncCountExceededException",
                    "Maximum of five resource data syncs per type",
                ));
            }
            let mut document = json!({"SyncName":name,"SyncType":kind,"SyncCreatedTime":now});
            if kind == "SyncToDestination" {
                if input.get("SyncSource").is_some() {
                    return Err(bad("SyncToDestination cannot specify SyncSource"));
                }
                document["S3Destination"] = destination(&input["S3Destination"])?;
                document["LastStatus"] = json!("InProgress");
            } else {
                if input.get("S3Destination").is_some() {
                    return Err(bad("SyncFromSource cannot specify S3Destination"));
                }
                document["SyncSource"] = source(&input["SyncSource"])?;
            }
            document
        }
        "DeleteResourceDataSync" | "UpdateResourceDataSync" => {
            if action == "UpdateResourceDataSync"
                && (kind != "SyncFromSource"
                    || input.get("SyncType").is_none()
                    || input.get("S3Destination").is_some())
            {
                return Err(bad(
                    "UpdateResourceDataSync requires SyncType SyncFromSource and SyncSource",
                ));
            }
            let existing = existing.ok_or_else(|| {
                Error::new(
                    "ResourceDataSyncNotFoundException",
                    "Resource data sync does not exist",
                )
            })?;
            if action == "DeleteResourceDataSync" {
                db.execute(
                    "DELETE FROM ssm_syncs WHERE account=?1 AND region=?2 AND name=?3 AND kind=?4",
                    params![ctx.account, ctx.region, name, kind],
                )?;
                return Ok(json!({}));
            }
            let mut document: Value = serde_json::from_str(&existing)?;
            document["SyncSource"] = source(&input["SyncSource"])?;
            document
        }
        _ => return Err(Error::unsupported(action)),
    };
    document["SyncLastModifiedTime"] = json!(now);
    if kind == "SyncFromSource" {
        if document["SyncSource"]["SourceType"] == "SingleAccountMultiRegions" {
            document["LastStatus"] = json!("InProgress");
            document
                .as_object_mut()
                .unwrap()
                .remove("LastSyncStatusMessage");
        } else {
            document["LastStatus"] = json!("Failed");
            document["SyncSource"]["State"] = json!("OrganizationNotExists");
            document["LastSyncStatusMessage"] =
                json!("Explorer organization sources are unavailable locally.");
        }
    }
    db.execute("INSERT INTO ssm_syncs(account,region,name,kind,document) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,name,kind) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,name,kind,document.to_string()])?;
    Ok(json!({}))
}

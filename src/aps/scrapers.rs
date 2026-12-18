use super::*;

pub(super) fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS aps_scrapers(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,id));")?;
    Ok(())
}

pub(super) fn load(db: &Connection, ctx: &Context, id: &str) -> Result<Option<Value>, Error> {
    let raw: Option<String> = db
        .query_row(
            "SELECT document FROM aps_scrapers WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(raw.map(|v| serde_json::from_str(&v)).transpose()?)
}

pub(super) fn save(db: &Connection, ctx: &Context, id: &str, doc: &Value) -> Result<(), Error> {
    db.execute("INSERT INTO aps_scrapers VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,id) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,id,doc.to_string()])?;
    Ok(())
}

fn identifier(value: &str, max: usize) -> Result<(), Error> {
    if value.len() > max
        || !value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b))
    {
        return Err(invalid("Invalid scraper identifier or alias"));
    }
    Ok(())
}

fn union<'a>(value: &'a Value, names: &[&str]) -> Result<(&'a str, &'a Value), Error> {
    let object = value
        .as_object()
        .filter(|o| o.len() == 1)
        .ok_or_else(|| invalid("Exactly one configuration member is required"))?;
    let (key, value) = object.iter().next().unwrap();
    if !names.contains(&key.as_str()) || !value.is_object() {
        return Err(invalid("Invalid configuration member"));
    }
    Ok((key, value))
}

fn resource_arn(value: &str, service: &str, resource: &str) -> Result<(), Error> {
    let parts: Vec<_> = value.splitn(6, ':').collect();
    if parts.len() != 6
        || parts[0] != "arn"
        || !parts[1].starts_with("aws")
        || !parts[1]
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || parts[2] != service
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || (service == "iam" && !parts[3].is_empty())
        || (service != "iam"
            && (parts[3].is_empty()
                || !parts[3]
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')))
        || !parts[5]
            .strip_prefix(resource)
            .is_some_and(|v| !v.is_empty())
    {
        return Err(invalid(format!("Invalid {service} resource ARN")));
    }
    Ok(())
}

fn network_ids(
    value: &Value,
    field: &str,
    prefix: &str,
    required_field: bool,
) -> Result<(), Error> {
    let Some(value) = value.get(field) else {
        return if required_field {
            Err(invalid(format!("{field} is required")))
        } else {
            Ok(())
        };
    };
    let values = value
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 5)
        .ok_or_else(|| invalid(format!("{field} must contain 1 to 5 IDs")))?;
    for v in values {
        if !v.as_str().is_some_and(|s| {
            s.len() <= 255
                && s.strip_prefix(prefix).is_some_and(|s| {
                    !s.is_empty()
                        && s.bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                })
        }) {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    Ok(())
}

fn validate(doc: &Value) -> Result<(), Error> {
    if let Some(value) = doc.get("alias") {
        identifier(
            value
                .as_str()
                .ok_or_else(|| invalid("alias must be a string"))?,
            100,
        )?;
    }
    let config = doc["scrapeConfiguration"]
        .as_object()
        .filter(|v| v.len() == 1)
        .ok_or_else(|| invalid("scrapeConfiguration requires configurationBlob"))?;
    let blob = config
        .get("configurationBlob")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("configurationBlob must be base64 encoded"))?;
    let bytes = STANDARD
        .decode(blob)
        .map_err(|_| invalid("configurationBlob must be base64 encoded"))?;
    let yaml: Value =
        serde_yaml_ng::from_slice(&bytes).map_err(|_| invalid("Invalid scraper YAML"))?;
    let jobs = yaml["scrape_configs"]
        .as_array()
        .ok_or_else(|| invalid("scrape_configs must be a list"))?;
    let mut names = std::collections::HashSet::new();
    for job in jobs {
        if !names.insert(required(job, "job_name")?) {
            return Err(invalid("Duplicate scrape job name"));
        }
    }
    let (kind, source) = union(&doc["source"], &["eksConfiguration", "vpcConfiguration"])?;
    if kind == "eksConfiguration" {
        resource_arn(required(source, "clusterArn")?, "eks", "cluster/")?;
    }
    network_ids(source, "subnetIds", "subnet-", true)?;
    network_ids(
        source,
        "securityGroupIds",
        "sg-",
        kind == "vpcConfiguration",
    )?;
    let (kind, destination) = union(
        &doc["destination"],
        &["ampConfiguration", "cloudWatchConfiguration"],
    )?;
    if kind == "ampConfiguration" {
        resource_arn(required(destination, "workspaceArn")?, "aps", "workspace/")?;
    } else {
        resource_arn(
            required(destination, "datasetArn")?,
            "cloudwatch",
            "dataset/",
        )?;
    }
    if let Some(roles) = doc.get("roleConfiguration") {
        if !roles.is_object() {
            return Err(invalid("roleConfiguration must be an object"));
        }
        for field in ["sourceRoleArn", "targetRoleArn"] {
            if roles.get(field).is_some() {
                resource_arn(required(roles, field)?, "iam", "role/")?;
            }
        }
    }
    if let Some(exporters) = doc.get("exporters") {
        let exporters = exporters
            .as_array()
            .filter(|v| v.len() <= 1)
            .ok_or_else(|| invalid("exporters must contain at most one exporter"))?;
        for exporter in exporters {
            let (kind, config) =
                union(exporter, &["openSearchConfiguration", "kafkaConfiguration"])?;
            if kind == "openSearchConfiguration" {
                resource_arn(required(config, "domainArn")?, "es", "domain/")?;
            } else {
                resource_arn(required(config, "clusterArn")?, "kafka", "cluster/")?;
                for field in ["topicFilter", "consumerGroupFilter"] {
                    if config.get(field).is_some() && required(config, field)?.chars().count() > 256
                    {
                        return Err(invalid("Exporter filter exceeds 256 characters"));
                    }
                }
            }
        }
    }
    Ok(())
}

fn logging(input: &Value, id: &str) -> Result<Value, Error> {
    let (_, destination) = union(&input["loggingDestination"], &["cloudWatchLogs"])?;
    let log = required(destination, "logGroupArn")?;
    resource_arn(log, "logs", "log-group:")?;
    let name = log
        .splitn(6, ':')
        .nth(5)
        .unwrap()
        .strip_prefix("log-group:")
        .unwrap()
        .strip_suffix(":*")
        .ok_or_else(|| invalid("logGroupArn must end with :*"))?;
    if name.is_empty()
        || name.len() > 512
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_#/".contains(&b))
    {
        return Err(invalid("Invalid log group name"));
    }
    let defaults = json!([{"type":"SERVICE_DISCOVERY"},{"type":"COLLECTOR"},{"type":"EXPORTER"}]);
    let components = input.get("scraperComponents").unwrap_or(&defaults);
    let items = components
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("scraperComponents must be a nonempty list"))?;
    for component in items {
        if !["SERVICE_DISCOVERY", "COLLECTOR", "EXPORTER"].contains(&required(component, "type")?) {
            return Err(invalid("Invalid scraper component type"));
        }
        if let Some(config) = component.get("config") {
            if !config.is_object() {
                return Err(invalid("Component config must be an object"));
            }
            if let Some(options) = config.get("options") {
                if !options
                    .as_object()
                    .is_some_and(|v| v.values().all(Value::is_string))
                {
                    return Err(invalid("Component options must be a string map"));
                }
            }
        }
    }
    Ok(
        json!({"scraperId":id,"status":{"statusCode":"ACTIVE"},"loggingDestination":input["loggingDestination"],"scraperComponents":components,"modifiedAt":now()}),
    )
}

fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let empty = json!({});
    let filters = input.get("filters").unwrap_or(&empty);
    let map = filters
        .as_object()
        .filter(|v| v.len() <= 4 && (input.get("filters").is_none() || !v.is_empty()))
        .ok_or_else(|| invalid("filters must contain 1 to 4 entries"))?;
    for (key, values) in map {
        if !["alias", "status", "sourceArn", "destinationArn"].contains(&key.as_str())
            || !values.as_array().is_some_and(|v| {
                !v.is_empty()
                    && v.len() <= 20
                    && v.iter().all(|v| {
                        v.as_str()
                            .is_some_and(|s| !s.is_empty() && s.chars().count() <= 256)
                    })
            })
        {
            return Err(invalid("Invalid scraper filter"));
        }
    }
    let scope = json!([ctx.account, ctx.region, "ListScrapers", filters]);
    let (limit, after) = page(input, &scope)?;
    let mut statement = db.prepare(
        "SELECT json_remove(document,'$.scrapeConfiguration','$.loggingConfiguration')
         FROM aps_scrapers WHERE account=?1 AND region=?2 AND id>?3 ORDER BY id",
    )?;
    let mut rows = statement.query(params![ctx.account, ctx.region, after])?;
    let mut items = Vec::new();
    while let Some(row) = rows.next()? {
        let doc: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
        let matches = map.iter().all(|(key, values)| {
            let value = match key.as_str() {
                "alias" => &doc["alias"],
                "status" => &doc["status"]["statusCode"],
                "sourceArn" => &doc["source"]["eksConfiguration"]["clusterArn"],
                _ => doc["destination"]["ampConfiguration"]
                    .get("workspaceArn")
                    .unwrap_or(&doc["destination"]["cloudWatchConfiguration"]["datasetArn"]),
            };
            values.as_array().unwrap().contains(value)
        });
        if matches {
            items.push(doc);
            if items.len() > limit {
                break;
            }
        }
    }
    let more = items.len() > limit;
    items.truncate(limit);
    let mut output = json!({"scrapers":items});
    if more {
        output["nextToken"] =
            json!(URL_SAFE_NO_PAD.encode(
                json!({"scope":scope,"after":items.last().unwrap()["scraperId"]}).to_string()
            ));
    }
    Ok(output)
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetDefaultScraperConfiguration" {
        return Ok(
            json!({"configuration":STANDARD.encode("global:\n  scrape_interval: 30s\nscrape_configs:\n  - job_name: kubernetes-pods\n    kubernetes_sd_configs:\n      - role: pod\n")}),
        );
    }
    if action == "ListScrapers" {
        return list(db, ctx, input);
    }
    if action != "CreateScraper" {
        identifier(required(input, "scraperId")?, 64)?;
    }
    with_receipt(db, ctx, action, input, input, || {
        if action == "CreateScraper" {
            let id = format!("s-{}", uuid::Uuid::new_v4());
            let time = now();
            let mut doc = json!({"scraperId":id,"arn":arn(ctx,&format!("scraper/{id}")),"roleArn":format!("arn:{}:iam::{}:role/aws-service-role/scraper.aps.amazonaws.com/AWSServiceRoleForAmazonPrometheusScraper",ctx.partition(),ctx.account),"status":{"statusCode":"ACTIVE"},"createdAt":time,"lastModifiedAt":time,"tags":tags(input.get("tags"))?,"scrapeConfiguration":input["scrapeConfiguration"],"source":input["source"],"destination":input["destination"]});
            for field in ["alias", "roleConfiguration", "exporters"] {
                if let Some(value) = input.get(field) {
                    doc[field] = value.clone();
                }
            }
            validate(&doc)?;
            save(db, ctx, &id, &doc)?;
            return Ok(creation(&doc, "scraperId"));
        }
        let id = required(input, "scraperId")?;
        let mut doc = load(db, ctx, id)?.ok_or_else(missing)?;
        match action {
            "DescribeScraper" => {
                doc.as_object_mut().unwrap().remove("loggingConfiguration");
                Ok(json!({"scraper":doc}))
            }
            "DeleteScraper" => {
                db.execute(
                    "DELETE FROM aps_scrapers WHERE account=?1 AND region=?2 AND id=?3",
                    params![ctx.account, ctx.region, id],
                )?;
                Ok(json!({"scraperId":id,"status":{"statusCode":"DELETING"}}))
            }
            "UpdateScraper" => {
                for field in [
                    "alias",
                    "scrapeConfiguration",
                    "destination",
                    "roleConfiguration",
                    "exporters",
                ] {
                    if let Some(value) = input.get(field) {
                        doc[field] = value.clone();
                    }
                }
                validate(&doc)?;
                doc["lastModifiedAt"] = json!(now());
                save(db, ctx, id, &doc)?;
                Ok(creation(&doc, "scraperId"))
            }
            "DescribeScraperLoggingConfiguration" => {
                Ok(doc.get("loggingConfiguration").ok_or_else(missing)?.clone())
            }
            "UpdateScraperLoggingConfiguration" => {
                doc["loggingConfiguration"] = logging(input, id)?;
                save(db, ctx, id, &doc)?;
                Ok(json!({"status":doc["loggingConfiguration"]["status"]}))
            }
            "DeleteScraperLoggingConfiguration" => {
                doc.as_object_mut()
                    .unwrap()
                    .remove("loggingConfiguration")
                    .ok_or_else(missing)?;
                save(db, ctx, id, &doc)?;
                Ok(json!({}))
            }
            _ => Err(Error::unsupported(&format!("AMP {action}"))),
        }
    })
}

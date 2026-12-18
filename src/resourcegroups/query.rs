use super::*;

pub(super) fn parse(input: &Value) -> Result<Value, Error> {
    if input["Type"] != "TAG_FILTERS_1_0" {
        return Err(bad("Only TAG_FILTERS_1_0 resource queries are supported"));
    }
    let source = text(input, "Query")?;
    if source.len() > 4096 {
        return Err(bad("Resource query exceeds 4096 bytes"));
    }
    let query: Value =
        serde_json::from_str(source).map_err(|_| bad("Query must contain valid JSON"))?;
    let object = query
        .as_object()
        .ok_or_else(|| bad("Query must be an object"))?;
    if object
        .keys()
        .any(|k| !matches!(k.as_str(), "ResourceTypeFilters" | "TagFilters"))
    {
        return Err(bad("Unsupported query field"));
    }
    let types = query["ResourceTypeFilters"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| bad("ResourceTypeFilters are required"))?;
    for kind in types {
        let kind = kind.as_str().ok_or_else(|| bad("Invalid resource type"))?;
        if kind != "AWS::AllSupported" && resource_type_service(kind).is_none() {
            return Err(bad(format!(
                "Resource type {kind} is not supported by the native catalog"
            )));
        }
    }
    if types.iter().any(|t| t == "AWS::AllSupported") && types.len() != 1 {
        return Err(bad("AllSupported must be the only resource type"));
    }
    if let Some(filters) = query.get("TagFilters") {
        let filters = filters
            .as_array()
            .filter(|f| f.len() <= 50)
            .ok_or_else(|| bad("Invalid TagFilters"))?;
        for filter in filters {
            let key = text(filter, "Key")?;
            if key.is_empty() || key.chars().count() > 128 {
                return Err(bad("Invalid tag filter key"));
            }
            if let Some(values) = filter.get("Values") {
                if !values.as_array().is_some_and(|v| {
                    v.len() <= 20
                        && v.iter()
                            .all(|v| v.as_str().is_some_and(|s| s.chars().count() <= 256))
                }) {
                    return Err(bad("Invalid tag filter values"));
                }
            }
        }
    }
    Ok(query)
}
fn resource_type_service(kind: &str) -> Option<&str> {
    match kind {
        "AWS::S3::Bucket" => Some("s3"),
        "AWS::SQS::Queue" => Some("sqs"),
        "AWS::Logs::LogGroup" => Some("logs"),
        "AWS::Lambda::Function" => Some("lambda"),
        "AWS::MSK::Cluster" | "AWS::MSK::Configuration" => Some("kafka"),
        "AWS::ApiGateway::RestApi"
        | "AWS::ApiGateway::Stage"
        | "AWS::ApiGateway::UsagePlan"
        | "AWS::ApiGateway::ApiKey" => Some("apigateway"),
        k if k.starts_with("AWS::EC2::") && catalog_type(k).is_some() => Some("ec2"),
        _ => None,
    }
}
fn catalog_type(kind: &str) -> Option<&'static str> {
    Some(match kind {
        "AWS::S3::Bucket" => "s3:bucket",
        "AWS::SQS::Queue" => "sqs:queue",
        "AWS::Logs::LogGroup" => "logs:log-group",
        "AWS::Lambda::Function" => "lambda:function",
        "AWS::MSK::Cluster" => "kafka:cluster",
        "AWS::MSK::Configuration" => "kafka:configuration",
        "AWS::ApiGateway::RestApi" => "apigateway:restapis",
        "AWS::ApiGateway::Stage" => "apigateway:restapis/stages",
        "AWS::ApiGateway::UsagePlan" => "apigateway:usageplans",
        "AWS::ApiGateway::ApiKey" => "apigateway:apikeys",
        "AWS::EC2::Instance" => "ec2:instance",
        "AWS::EC2::VPC" => "ec2:vpc",
        "AWS::EC2::Subnet" => "ec2:subnet",
        "AWS::EC2::SecurityGroup" => "ec2:security-group",
        "AWS::EC2::Volume" => "ec2:volume",
        "AWS::EC2::Snapshot" => "ec2:snapshot",
        "AWS::EC2::Image" => "ec2:image",
        "AWS::EC2::NetworkInterface" => "ec2:network-interface",
        "AWS::EC2::RouteTable" => "ec2:route-table",
        "AWS::EC2::InternetGateway" => "ec2:internet-gateway",
        "AWS::EC2::NatGateway" => "ec2:natgateway",
        "AWS::EC2::CapacityReservation" => "ec2:capacity-reservation",
        _ => return None,
    })
}
const TYPES: &[&str] = &[
    "AWS::S3::Bucket",
    "AWS::SQS::Queue",
    "AWS::Logs::LogGroup",
    "AWS::Lambda::Function",
    "AWS::MSK::Cluster",
    "AWS::MSK::Configuration",
    "AWS::ApiGateway::RestApi",
    "AWS::ApiGateway::Stage",
    "AWS::ApiGateway::UsagePlan",
    "AWS::ApiGateway::ApiKey",
    "AWS::EC2::Instance",
    "AWS::EC2::VPC",
    "AWS::EC2::Subnet",
    "AWS::EC2::SecurityGroup",
    "AWS::EC2::Volume",
    "AWS::EC2::Snapshot",
    "AWS::EC2::Image",
    "AWS::EC2::NetworkInterface",
    "AWS::EC2::RouteTable",
    "AWS::EC2::InternetGateway",
    "AWS::EC2::NatGateway",
    "AWS::EC2::CapacityReservation",
];

#[cfg(feature = "ssm")]
pub(super) fn local_search(
    db: &Connection,
    ctx: &Context,
    query: &Value,
) -> Result<Vec<Value>, Error> {
    let types = query["ResourceTypeFilters"].as_array().unwrap();
    let all = types.iter().any(|v| v == "AWS::AllSupported");
    if !all && types.iter().any(|t| t.as_str().and_then(resource_type_service).is_none()) {
        return Err(Error::unsupported("SSM target type outside the local resource catalog"));
    }
    let mut rows = Vec::new();
    for (service, _, enabled) in crate::tagging_catalog::OWNERS {
        if !all
            && !types
                .iter()
                .any(|t| resource_type_service(t.as_str().unwrap()) == Some(service))
        {
            continue;
        }
        if !enabled {
            return Err(Error::unsupported(
                "SSM resource groups require local resource owners",
            ));
        }
        for row in crate::tagging_catalog::catalog(db, ctx, service)? {
            if let Some(row) = matching(query, &row) {
                rows.push(row);
            }
        }
    }
    rows.sort_by(|a, b| a["ResourceArn"].as_str().cmp(&b["ResourceArn"].as_str()));
    rows.dedup();
    Ok(rows)
}

fn matching(query: &Value, row: &Value) -> Option<Value> {
    let kind = TYPES
        .iter()
        .find(|t| catalog_type(t).is_some_and(|t| row["ResourceType"] == t))?;
    let types = query["ResourceTypeFilters"].as_array().unwrap();
    if !types.iter().any(|t| t == "AWS::AllSupported" || t == kind) {
        return None;
    }
    let matches = query["TagFilters"]
        .as_array()
        .into_iter()
        .flatten()
        .all(|filter| {
            let Some(value) = row["Tags"].get(filter["Key"].as_str().unwrap()) else {
                return false;
            };
            filter["Values"]
                .as_array()
                .is_none_or(|v| v.is_empty() || v.contains(value))
        });
    matches.then(|| json!({"ResourceArn":row["ResourceARN"],"ResourceType":kind}))
}

pub(super) async fn search(
    store: &Store,
    ctx: &Context,
    query: &Value,
    discovery: Option<&Discovery>,
) -> Result<Vec<Value>, Error> {
    let types = query["ResourceTypeFilters"].as_array().unwrap();
    let all = types.iter().any(|v| v == "AWS::AllSupported");
    let mut rows = Vec::new();
    let publication = discovery.map(Discovery::publication).transpose()?;
    for (service, table, enabled) in crate::tagging_catalog::OWNERS {
        if !all
            && !types
                .iter()
                .any(|t| resource_type_service(t.as_str().unwrap()) == Some(service))
        {
            continue;
        }
        let retained: bool = store.lock()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |r| r.get(0),
        )?;
        if !enabled && retained {
            return Err(Error::new(
                "ServiceDisabled",
                "Resource owner module is disabled",
            ));
        }
        if !enabled
            && publication
                .as_ref()
                .is_none_or(|p| p["services"].get(*service).is_none())
        {
            continue;
        }
        let mut after = String::new();
        loop {
            let request = json!({"Service":service,"After":after});
            let response = if *enabled {
                crate::tagging_catalog::handle(store, ctx, "Catalog", &request, discovery).await?
            } else {
                discovery
                    .unwrap()
                    .json_with_headers(ctx, service, "AwsEmulatedTagging.Catalog", &request, None)
                    .await?
            };
            for row in response["Resources"]
                .as_array()
                .ok_or_else(|| Error::internal("Invalid resource catalog"))?
            {
                if let Some(row) = matching(query, row) {
                    rows.push(row);
                }
            }
            let next = response["Next"].as_str().unwrap_or_default();
            if next.is_empty() {
                break;
            }
            if next <= after.as_str() {
                return Err(Error::internal("Resource catalog cursor did not advance"));
            }
            after = next.to_owned();
        }
    }
    rows.sort_by(|a, b| a["ResourceArn"].as_str().cmp(&b["ResourceArn"].as_str()));
    rows.dedup();
    Ok(rows)
}

pub(super) fn page(
    db: &Connection,
    ctx: &Context,
    scope: &str,
    input: &Value,
    rows: Vec<Value>,
) -> Result<(Vec<Value>, Option<String>), Error> {
    let max = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|n| (1..=50).contains(n))
                .ok_or_else(|| bad("MaxResults must be between 1 and 50"))
        })
        .transpose()?
        .unwrap_or(50) as usize;
    let scope = json!([ctx.account, ctx.region, scope]).to_string();
    let now = chrono::Utc::now().timestamp_millis();
    db.execute(
        "DELETE FROM resource_group_pages WHERE last_read<=?1",
        [now - 900_000],
    )?;
    let selected = if let Some(token) = input.get("NextToken") {
        let token = token
            .as_str()
            .filter(|t| !t.is_empty() && t.len() <= 8192)
            .ok_or_else(|| bad("Invalid NextToken"))?;
        let stored: Option<String> = db
            .query_row(
                "SELECT remaining FROM resource_group_pages WHERE token=?1 AND generation=?2",
                params![token, scope],
                |r| r.get(0),
            )
            .optional()?;
        let previous: Vec<Value> = serde_json::from_str(
            &stored.ok_or_else(|| bad("Invalid or expired NextToken scope"))?,
        )?;
        let identity = |row: &Value| {
            row.get("ResourceArn")
                .or_else(|| row.get("GroupArn"))
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        };
        let current: std::collections::HashMap<_, _> =
            rows.into_iter().map(|row| (identity(&row), row)).collect();
        previous
            .into_iter()
            .filter_map(|v| current.get(&identity(&v)).cloned())
            .collect::<Vec<_>>()
    } else {
        rows
    };
    let result = selected.iter().take(max).cloned().collect::<Vec<_>>();
    let next = if selected.len() > max {
        let token = STANDARD.encode(uuid::Uuid::new_v4().to_string());
        db.execute("DELETE FROM resource_group_pages WHERE token IN(SELECT token FROM resource_group_pages ORDER BY ordinal DESC LIMIT -1 OFFSET 255)",[])?;
        db.execute("INSERT INTO resource_group_pages(token,generation,filter,remaining,last_read,ordinal) VALUES(?1,?2,'',?3,?4,(SELECT COALESCE(MAX(ordinal),0)+1 FROM resource_group_pages))",params![token,scope,json!(selected[max..]).to_string(),now])?;
        Some(token)
    } else {
        None
    };
    Ok((result, next))
}
pub(super) fn response((rows, next): (Vec<Value>, Option<String>), field: &str) -> Value {
    let mut result = json!({});
    if let Some(next) = next {
        result["NextToken"] = json!(next);
    }
    result[field] = json!(rows);
    result
}

pub(super) fn groups(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let filters = input.get("Filters").cloned().unwrap_or(json!([]));
    let filters = filters
        .as_array()
        .ok_or_else(|| bad("Filters must be an array"))?;
    for filter in filters {
        if !matches!(
            filter["Name"].as_str(),
            Some("resource-type" | "configuration-type" | "owner" | "display-name" | "criticality")
        ) || !filter["Values"]
            .as_array()
            .is_some_and(|v| (1..=5).contains(&v.len()) && v.iter().all(Value::is_string))
        {
            return Err(bad("Invalid group filter"));
        }
    }
    let mut statement = db.prepare(
        "SELECT document FROM resource_groups WHERE account=?1 AND region=?2 ORDER BY name",
    )?;
    let docs = statement
        .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut groups = Vec::new();
    for doc in docs {
        let doc: Value = serde_json::from_str(&doc)?;
        let matches = filters.iter().all(|filter| {
            filter["Values"].as_array().unwrap().iter().any(|v| {
                match filter["Name"].as_str().unwrap() {
                    "configuration-type" => doc["GroupConfiguration"]["Configuration"]
                        .as_array()
                        .is_some_and(|cs| cs.iter().any(|c| c["Type"] == *v)),
                    "resource-type" => {
                        if let Some(query) = doc.get("ResourceQuery") {
                            parse(query).ok().is_some_and(|q| {
                                q["ResourceTypeFilters"]
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .any(|t| t == v || t == "AWS::AllSupported")
                            })
                        } else {
                            v == RESOURCE
                        }
                    }
                    "owner" => doc["Group"]["Owner"] == *v,
                    "display-name" => doc["Group"]["DisplayName"] == *v,
                    "criticality" => doc["Group"]["Criticality"].to_string() == v.as_str().unwrap(),
                    _ => false,
                }
            })
        });
        if matches {
            groups.push(doc["Group"].clone());
        }
    }
    let mut result = response(
        page(
            db,
            ctx,
            &format!("groups/{}", json!(filters)),
            input,
            groups,
        )?,
        "Groups",
    );
    result["GroupIdentifiers"] = json!(
        result["Groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| {
                let mut id = g.clone();
                let name = id.as_object_mut().unwrap().remove("Name").unwrap();
                id["GroupName"] = name;
                id
            })
            .collect::<Vec<_>>()
    );
    Ok(result)
}

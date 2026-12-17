//! AWS PrivateLink managed rules evaluated from published endpoint metric samples.
//! https://docs.aws.amazon.com/vpc/latest/privatelink/privatelink-cloudwatch-metrics.html
//! This does not infer network traffic or synthesize missing endpoint observations.
//! Gauge reports sum supplied samples, not reconstructed simultaneous connection peaks.
//! Resource ownership is ARN-scoped; standalone CloudWatch does not discover EC2 resources.
use super::*;

const TEMPLATES: [(&str, &str); 4] = [
    (
        "VpcEndpointService-ActiveConnectionsByEndpointId-v1",
        "ActiveConnections",
    ),
    ("VpcEndpointService-BytesByEndpointId-v1", "BytesProcessed"),
    (
        "VpcEndpointService-NewConnectionsByEndpointId-v1",
        "NewConnections",
    ),
    (
        "VpcEndpointService-RstPacketsByEndpointId-v1",
        "RstPacketsSent",
    ),
];
fn resource<'a>(ctx: &Context, arn: &'a str) -> Result<&'a str, Error> {
    let prefix = format!(
        "arn:{}:ec2:{}:{}:vpc-endpoint-service/",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    arn.strip_prefix(&prefix).filter(|id| id.starts_with("vpce-svc-") && id.len()>9 && id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'))
        .ok_or_else(||invalid("ResourceARN must identify a PrivateLink endpoint service in this account and Region"))
}
fn rule_name(template: &str, service: &str) -> String {
    format!("{template}-{service}")
}

pub(super) fn list(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let arn = required(input, "ResourceARN")?;
    let service = resource(ctx, arn)?;
    let limit = input
        .get("MaxResults")
        .map(|v| {
            v.as_u64()
                .filter(|v| (1..=500).contains(v))
                .ok_or_else(|| invalid("MaxResults must be 1 to 500"))
        })
        .transpose()?
        .unwrap_or(500) as usize;
    let mut filters = input.clone();
    filters.as_object_mut().unwrap().remove("MaxResults");
    let binding = scope(ctx, "ListManagedInsightRules", &filters);
    let bad = || Error::new("InvalidNextToken", "Invalid managed-rule token");
    let offset = if let Some(token) = input.get("NextToken") {
        let value: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token.as_str().ok_or_else(bad)?)
                .map_err(|_| bad())?,
        )
        .map_err(|_| bad())?;
        if value["scope"] != binding {
            return Err(bad());
        }
        value["offset"]
            .as_u64()
            .filter(|v| *v < TEMPLATES.len() as u64)
            .ok_or_else(bad)? as usize
    } else {
        0
    };
    let mut descriptions = Vec::new();
    for (template, _) in TEMPLATES.iter().skip(offset).take(limit) {
        let mut description = json!({"TemplateName":template,"ResourceARN":arn});
        match load(db, ctx, &rule_name(template, service)) {
            Ok((_, doc)) if doc["TemplateName"] == *template && doc["ResourceARN"] == arn => {
                description["RuleState"] = json!({"RuleName":doc["Name"],"State":doc["State"]});
            }
            Ok(_) => (),
            Err(e) if e.code == "ResourceNotFoundException" => (),
            Err(e) => return Err(e),
        }
        descriptions.push(description);
    }
    let mut result = json!({"ManagedRules":descriptions});
    if offset + limit < TEMPLATES.len() {
        result["NextToken"] = json!(
            URL_SAFE_NO_PAD.encode(json!({"scope":binding,"offset":offset+limit}).to_string())
        );
    }
    Ok(result)
}
pub(super) fn put(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let rules = input["ManagedRules"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 100)
        .ok_or_else(|| invalid("ManagedRules must contain 1 to 100 entries"))?;
    let mut failures = Vec::new();
    for rule in rules {
        // Keep successful rules when another entry fails, as this API returns PartialFailure.
        db.execute_batch("SAVEPOINT managed_rule")?;
        let result = put_one(db, ctx, rule);
        if let Err(error) = result {
            db.execute_batch("ROLLBACK TO managed_rule; RELEASE managed_rule")?;
            failures.push(json!({"FailureResource":rule["ResourceARN"],"ExceptionType":error.code,"FailureCode":error.code,"FailureDescription":error.message}));
        } else {
            db.execute_batch("RELEASE managed_rule")?;
        }
    }
    Ok(json!({"Failures":failures}))
}
fn put_one(db: &Connection, ctx: &Context, input: &Value) -> Result<(), Error> {
    let template = required(input, "TemplateName")?;
    let (_, metric) = TEMPLATES
        .iter()
        .find(|(name, _)| *name == template)
        .ok_or_else(|| invalid("Unsupported managed rule template"))?;
    let arn = required(input, "ResourceARN")?;
    let service = resource(ctx, arn)?;
    let tags = dashboards::tags(input.get("Tags"))?;
    let name = rule_name(template, service);
    valid_name(&name)?;
    match load(db, ctx, &name) {
        Ok((id, mut doc)) => {
            if doc["TemplateName"] != template || doc["ResourceARN"] != arn {
                return Err(invalid("Rule name already belongs to another rule"));
            }
            doc["State"] = json!("ENABLED");
            db.execute(
                "UPDATE cloudwatch_contributor_rules SET document=?2 WHERE id=?1",
                params![id, doc.to_string()],
            )?;
        }
        Err(e) if e.code == "ResourceNotFoundException" => {
            let definition = json!({"Schema":{"Name":"PrivateLinkContributorInsights","Version":1},"Contribution":{"Keys":["VPC Endpoint Id"],"ValueOf":metric},"AggregateOn":"Sum"});
            let id = create_provider(db, ctx, &name, &definition)?;
            let (_, mut doc) = load(db, ctx, &name)?;
            doc["Schema"] = json!("PrivateLinkContributorInsightsRule/1");
            doc["TemplateName"] = json!(template);
            doc["ResourceARN"] = json!(arn);
            db.execute(
                "UPDATE cloudwatch_contributor_rules SET document=?2,tags=?3 WHERE id=?1",
                params![id, doc.to_string(), serde_json::to_string(&tags)?],
            )?;
        }
        Err(e) => return Err(e),
    }
    Ok(())
}

pub(in crate::cloudwatch) fn observe(
    db: &Connection,
    ctx: &Context,
    namespace: &str,
    datum: &Value,
    timestamp: f64,
    samples: &[(f64, f64, f64, f64)],
) -> Result<(), Error> {
    if namespace != "AWS/PrivateLinkServices" {
        return Ok(());
    }
    let Some((template, _)) = TEMPLATES
        .iter()
        .find(|(_, metric)| datum["MetricName"] == *metric)
    else {
        return Ok(());
    };
    let Some(dims) = datum["Dimensions"].as_array() else {
        return Ok(());
    };
    // Aggregate/AZ/load-balancer metrics would double-count endpoint totals.
    if dims.len() != 2 {
        return Ok(());
    }
    let dimension = |name: &str| {
        dims.iter()
            .find(|d| d["Name"] == name)
            .and_then(|d| d["Value"].as_str())
    };
    let (Some(service), Some(endpoint)) = (dimension("Service Id"), dimension("VPC Endpoint Id"))
    else {
        return Ok(());
    };
    let (id, doc) = match load(db, ctx, &rule_name(template, service)) {
        Ok(row) => row,
        Err(e) if e.code == "ResourceNotFoundException" => return Ok(()),
        Err(e) => return Err(e),
    };
    if doc["TemplateName"] != *template || doc["State"] != "ENABLED" {
        return Ok(());
    }
    for (_, sum, _, _) in samples {
        if *sum < 0.0 {
            return Err(invalid(
                "PrivateLink metric contributions must be nonnegative",
            ));
        }
        db.execute("INSERT INTO cloudwatch_contributor_events(rule_id,timestamp,keys,value) VALUES(?1,?2,?3,?4)",params![id,timestamp,json!([endpoint]).to_string(),sum])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn managed_privatelink_lifecycle_reports_and_restart() {
        let root = std::env::current_dir()
            .unwrap()
            .join(".work")
            .join(format!("managed-privatelink-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("state.sqlite");
        let mut store = Store::open(&path).unwrap();
        let ctx = Context {
            account: "000000000000".into(),
            region: "us-east-1".into(),
            endpoint: String::new(),
            identity: None,
            access_key: "test".into(),
        };
        let arn =
            "arn:aws:ec2:us-east-1:000000000000:vpc-endpoint-service/vpce-svc-0123456789abcdef0";
        let call = |s: &Store, action: &str, input: Value| {
            crate::cloudwatch::handle(s, &ctx, action, &input).unwrap()
        };
        let page = call(
            &store,
            "ListManagedInsightRules",
            json!({"ResourceARN":arn,"MaxResults":2}),
        );
        assert_eq!(page["ManagedRules"].as_array().unwrap().len(), 2);
        assert!(page["ManagedRules"][0].get("RuleState").is_none());
        let next = call(
            &store,
            "ListManagedInsightRules",
            json!({"ResourceARN":arn,"NextToken":page["NextToken"]}),
        );
        assert_eq!(next["ManagedRules"].as_array().unwrap().len(), 2);
        assert!(
            crate::cloudwatch::handle(
                &store,
                &ctx,
                "ListManagedInsightRules",
                &json!({"ResourceARN":format!("{arn}x"),"NextToken":page["NextToken"]})
            )
            .is_err()
        );
        let template = TEMPLATES[1].0;
        let enabled = call(
            &store,
            "PutManagedInsightRules",
            json!({"ManagedRules":[{"TemplateName":template,"ResourceARN":arn,"Tags":[{"Key":"team","Value":"metrics"}]},{"TemplateName":"invented","ResourceARN":arn}]}),
        );
        assert_eq!(enabled["Failures"].as_array().unwrap().len(), 1);
        let name = rule_name(template, "vpce-svc-0123456789abcdef0");
        let at = now();
        let metric = |endpoint: &str, value: f64| json!({"MetricName":"BytesProcessed","Timestamp":at,"Dimensions":[{"Name":"Service Id","Value":"vpce-svc-0123456789abcdef0"},{"Name":"VPC Endpoint Id","Value":endpoint}],"Value":value});
        call(
            &store,
            "PutMetricData",
            json!({"Namespace":"AWS/PrivateLinkServices","MetricData":[metric("vpce-a",7.0),metric("vpce-b",4.0),metric("vpce-a",3.0)]}),
        );
        let query = json!({"RuleName":name,"StartTime":at-1.0,"EndTime":at+60.0,"Period":60,"MaxContributorCount":100});
        let report = call(&store, "GetInsightRuleReport", query.clone());
        assert_eq!(report["AggregateValue"], 14.0);
        assert_eq!(report["ApproximateUniqueCount"], 2);
        assert_eq!(report["Contributors"][0]["Keys"], json!(["vpce-a"]));
        assert_eq!(report["Contributors"][0]["ApproximateAggregateValue"], 10.0);
        assert!(
            crate::cloudwatch::handle(
                &store,
                &ctx,
                "PutInsightRule",
                &json!({"RuleName":name,"RuleDefinition":"{}"})
            )
            .is_err()
        );
        call(&store, "DisableInsightRules", json!({"RuleNames":[name]}));
        call(
            &store,
            "PutMetricData",
            json!({"Namespace":"AWS/PrivateLinkServices","MetricData":[metric("vpce-a",100.0)]}),
        );
        assert_eq!(
            call(&store, "GetInsightRuleReport", query.clone())["AggregateValue"],
            14.0
        );
        drop(store);
        store = Store::open(&path).unwrap();
        call(
            &store,
            "PutManagedInsightRules",
            json!({"ManagedRules":[{"TemplateName":template,"ResourceARN":arn}]}),
        );
        call(
            &store,
            "PutMetricData",
            json!({"Namespace":"AWS/PrivateLinkServices","MetricData":[metric("vpce-b",6.0)]}),
        );
        assert_eq!(
            call(&store, "GetInsightRuleReport", query.clone())["AggregateValue"],
            20.0
        );
        let other = Context {
            account: "111111111111".into(),
            ..ctx.clone()
        };
        assert!(
            crate::cloudwatch::handle(
                &store,
                &other,
                "ListManagedInsightRules",
                &json!({"ResourceARN":arn})
            )
            .is_err()
        );
        call(&store, "DeleteInsightRules", json!({"RuleNames":[name]}));
        assert!(crate::cloudwatch::handle(&store, &ctx, "GetInsightRuleReport", &query).is_err());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}

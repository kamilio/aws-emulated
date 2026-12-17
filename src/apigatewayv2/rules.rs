use super::*;

pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    uri: &Uri,
    path: &[String],
    input: &Value,
) -> Result<(StatusCode, Value), Error> {
    if !(4..=5).contains(&path.len()) {
        return Err(missing());
    }
    let domain = &path[2];
    if path.len() == 4 && *method == Method::GET {
        for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        {
            if key == "maxResults"
                && value
                    .parse::<usize>()
                    .ok()
                    .is_none_or(|size| !(1..=100).contains(&size))
            {
                return Err(invalid("maxResults must be between 1 and 100"));
            }
        }
        let mut stmt = db.prepare("SELECT id,priority,document FROM apigateway_routing_rules WHERE account=?1 AND region=?2 AND domain=?3 ORDER BY priority")?;
        let entries = stmt
            .query_map(params![ctx.account, ctx.region, domain], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .map(|row| {
                let (id, priority, document) = row?;
                Ok((
                    format!("{priority:07}:{id}"),
                    serde_json::from_str::<Value>(&document)?,
                ))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let mut page = control::page(ctx, uri, entries)?;
        page["routingRules"] = page
            .as_object_mut()
            .expect("page")
            .remove("items")
            .expect("items");
        return Ok((StatusCode::OK, page));
    }
    let create = path.len() == 4 && *method == Method::POST;
    let id = if create {
        super::id()
    } else {
        path.get(4).ok_or_else(missing)?.clone()
    };
    if !create {
        let document: String = db.query_row("SELECT document FROM apigateway_routing_rules WHERE account=?1 AND region=?2 AND domain=?3 AND id=?4", params![ctx.account,ctx.region,domain,id], |r| r.get(0)).optional()?.ok_or_else(missing)?;
        match method.as_str() {
            "GET" => return Ok((StatusCode::OK, serde_json::from_str(&document)?)),
            "DELETE" => {
                db.execute("DELETE FROM apigateway_routing_rules WHERE account=?1 AND region=?2 AND domain=?3 AND id=?4", params![ctx.account, ctx.region, domain, id])?;
                return Ok((StatusCode::NO_CONTENT, json!({})));
            }
            "PUT" => {}
            _ => return Err(Error::unsupported(method.as_str())),
        }
    }
    if input
        .as_object()
        .expect("input")
        .keys()
        .any(|key| !matches!(key.as_str(), "priority" | "conditions" | "actions"))
    {
        return Err(invalid("Invalid routing rule field"));
    }
    let priority = input["priority"]
        .as_i64()
        .filter(|priority| (1..=1_000_000).contains(priority))
        .ok_or_else(|| invalid("priority must be an integer between 1 and 1000000"))?;
    if create && db.query_row("SELECT count(*) FROM apigateway_routing_rules WHERE account=?1 AND region=?2 AND domain=?3", params![ctx.account,ctx.region,domain], |r| r.get::<_,i64>(0))? >= 50 {
        let mut error = Error::new("TooManyRequestsException", "Maximum of 50 routing rules per domain");
        error.status = StatusCode::TOO_MANY_REQUESTS;
        return Err(error);
    }
    if db.query_row("SELECT EXISTS(SELECT 1 FROM apigateway_routing_rules WHERE account=?1 AND region=?2 AND domain=?3 AND priority=?4 AND id<>?5)", params![ctx.account,ctx.region,domain,priority,id], |r| r.get::<_,bool>(0))? {
        return Err(conflict("Routing rule priority already exists"));
    }
    super::conditions::validate(&input["conditions"])?;
    let actions = input["actions"]
        .as_array()
        .filter(|actions| actions.len() == 1)
        .ok_or_else(|| invalid("Exactly one invokeApi action is required"))?;
    let action = actions[0]
        .as_object()
        .filter(|action| action.len() == 1 && action.contains_key("invokeApi"))
        .ok_or_else(|| invalid("Invalid routing rule action"))?;
    let target = &action["invokeApi"];
    if target.as_object().is_none_or(|target| {
        target
            .keys()
            .any(|key| !matches!(key.as_str(), "apiId" | "stage" | "stripBasePath"))
    }) {
        return Err(invalid("Invalid invokeApi action"));
    }
    let api = required(target, "apiId")?;
    let stage = required(target, "stage")?;
    if stage.len() > 128
        || target
            .get("stripBasePath")
            .is_some_and(|value| !value.is_boolean())
    {
        return Err(invalid("Invalid invokeApi stage or stripBasePath"));
    }
    let rest_enabled: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='rest_gateway_apis')", [], |row| row.get(0))?;
    if !rest_enabled {
        return Err(invalid("Routing rules require a REST API stage"));
    }
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM rest_gateway_apis a JOIN rest_gateway_resources s ON s.api=a.id WHERE a.id=?1 AND a.account=?2 AND a.region=?3 AND s.kind='stages' AND s.id=?4)", params![api, ctx.account, ctx.region, stage], |row| row.get(0))?;
    if !exists {
        return Err(invalid("Routing rule target REST API stage does not exist"));
    }
    let value = json!({
        "actions": input["actions"],
        "conditions": input["conditions"],
        "priority": priority,
        "routingRuleId": id,
        "routingRuleArn": format!("arn:{}:apigateway:{}::/domainnames/{domain}/routingrules/{id}", ctx.partition(), ctx.region),
    });
    db.execute("INSERT INTO apigateway_routing_rules(account,region,domain,id,priority,document) VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(account,region,domain,id) DO UPDATE SET priority=excluded.priority,document=excluded.document", params![ctx.account, ctx.region, domain, id, priority, value.to_string()])?;
    Ok((
        if create {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        value,
    ))
}

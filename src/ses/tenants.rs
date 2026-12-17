//! Tenant catalogs and resource ownership used by the ordinary local sender.
use super::*;

pub(super) fn arn(ctx: &Context, kind: &str, name: &str) -> String {
    format!(
        "arn:{}:ses:{}:{}:{kind}/{name}",
        ctx.partition(),
        ctx.region,
        ctx.account
    )
}
pub(super) fn resources(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut stmt=db.prepare("SELECT document FROM ses_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY name")?;
    stmt.query_map(params![ctx.account, ctx.region, kind], |r| {
        r.get::<_, String>(0)
    })?
    .map(|r| Ok(serde_json::from_str(&r?)?))
    .collect()
}
pub(super) fn page(
    ctx: &Context,
    action: &str,
    input: &Value,
    key: &str,
    rows: Vec<Value>,
) -> Result<Value, Error> {
    let mut filter = input.clone();
    filter.as_object_mut().unwrap().remove("NextToken");
    filter.as_object_mut().unwrap().remove("PageSize");
    let scope = json!([ctx.account, ctx.region, action, filter]);
    let offset = if let Some(token) = input.get("NextToken") {
        let token: Value = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(token.as_str().ok_or_else(|| invalid("Invalid NextToken"))?)
                .map_err(|_| invalid("Invalid NextToken"))?,
        )
        .map_err(|_| invalid("Invalid NextToken"))?;
        if token["scope"] != scope {
            return Err(invalid("NextToken belongs to another listing"));
        }
        token["offset"]
            .as_u64()
            .ok_or_else(|| invalid("Invalid NextToken"))? as usize
    } else {
        0
    };
    let limit = match input.get("PageSize") {
        None => 100,
        Some(v) => v
            .as_u64()
            .filter(|n| (1..=1000).contains(n))
            .ok_or_else(|| invalid("PageSize must be 1 to 1000"))? as usize,
    };
    if offset > rows.len() {
        return Err(invalid("Invalid NextToken"));
    }
    let end = offset.saturating_add(limit).min(rows.len());
    let mut output = json!({key:rows[offset..end]});
    if end < rows.len() {
        output["NextToken"] =
            json!(URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":end}).to_string()));
    }
    Ok(output)
}
fn resource(db: &Connection, ctx: &Context, value: &str) -> Result<(&'static str, String), Error> {
    let prefix = format!(
        "arn:{}:ses:{}:{}:",
        ctx.partition(),
        ctx.region,
        ctx.account
    );
    let (kind, name) = value
        .strip_prefix(&prefix)
        .and_then(|v| v.split_once('/'))
        .ok_or_else(|| invalid("Resource ARN belongs to another account or region"))?;
    let kind = match kind {
        "identity" => "identity",
        "configuration-set" => "configuration-set",
        "template" => "template",
        _ => {
            return Err(invalid(
                "Tenant resources must be identities, configuration sets or templates",
            ));
        }
    };
    load(db, ctx, kind, name)?;
    Ok((kind, name.to_owned()))
}
fn resource_type(kind: &str) -> &str {
    match kind {
        "identity" => "EMAIL_IDENTITY",
        "configuration-set" => "CONFIGURATION_SET",
        _ => "EMAIL_TEMPLATE",
    }
}
fn association(tenant: &Value, arn: &str) -> String {
    json!([tenant["TenantId"], arn]).to_string()
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateTenant" => {
            let n = required(input, "TenantName")?;
            name(n)?;
            let id = uuid::Uuid::new_v4().to_string();
            let attrs = super::suppression::attributes(
                input.get("SuppressionAttributes").unwrap_or(&json!({})),
                true,
            )?;
            let tenant = json!({"TenantName":n,"TenantId":id,"TenantArn":arn(ctx,"tenant",&format!("{n}/{id}")),"CreatedTimestamp":now(),"SendingStatus":"ENABLED","Tags":tags(input.get("Tags"))?,"SuppressionAttributes":attrs});
            create(db, ctx, "tenant", n, &tenant)?;
            Ok(tenant)
        }
        "GetTenant" => Ok(json!({"Tenant":load(db,ctx,"tenant",required(input,"TenantName")?)?})),
        "DeleteTenant" => {
            let n = required(input, "TenantName")?;
            let t = load(db, ctx, "tenant", n)?;
            db.execute("DELETE FROM ses_resources WHERE account=?1 AND region=?2 AND ((kind='tenant-resource' AND json_extract(document,'$.TenantId')=?3) OR kind=?4)",params![ctx.account,ctx.region,required(&t,"TenantId")?,format!("suppressed:{}",required(&t,"TenantId")?)])?;
            delete(db, ctx, "tenant", n)?;
            Ok(json!({}))
        }
        "CreateTenantResourceAssociation" | "DeleteTenantResourceAssociation" => {
            let t = load(db, ctx, "tenant", required(input, "TenantName")?)?;
            let value = required(input, "ResourceArn")?;
            let (kind, _) = resource(db, ctx, value)?;
            let id = association(&t, value);
            if action.starts_with("Create") {
                create(
                    db,
                    ctx,
                    "tenant-resource",
                    &id,
                    &json!({"TenantName":t["TenantName"],"TenantId":t["TenantId"],"ResourceArn":value,"ResourceType":resource_type(kind),"AssociatedTimestamp":now()}),
                )?;
            } else {
                load(db, ctx, "tenant-resource", &id)?;
                delete(db, ctx, "tenant-resource", &id)?;
            }
            Ok(json!({}))
        }
        "ListTenants" => {
            let mut rows = resources(db, ctx, "tenant")?;
            for (k, v) in filter(input)? {
                let v = v
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("Invalid tenant filter"))?;
                match k.as_str() {
                    "TENANT_NAME_CONTAINS" => {
                        rows.retain(|t| t["TenantName"].as_str().unwrap().contains(v))
                    }
                    "SENDING_STATUS" if ["ENABLED", "DISABLED", "REINSTATED"].contains(&v) => {
                        rows.retain(|t| t["SendingStatus"] == v)
                    }
                    _ => return Err(invalid("Invalid tenant filter")),
                }
            }
            for row in &mut rows {
                row.as_object_mut().unwrap().remove("Tags");
                row.as_object_mut().unwrap().remove("SuppressionAttributes");
            }
            page(ctx, action, input, "Tenants", rows)
        }
        "ListTenantResources" | "ListResourceTenants" => {
            let mut rows = resources(db, ctx, "tenant-resource")?;
            let key = if action == "ListTenantResources" {
                let t = load(db, ctx, "tenant", required(input, "TenantName")?)?;
                rows.retain(|r| r["TenantId"] == t["TenantId"]);
                for (k, v) in filter(input)? {
                    if k != "RESOURCE_TYPE"
                        || !v.as_str().is_some_and(|v| {
                            ["EMAIL_IDENTITY", "CONFIGURATION_SET", "EMAIL_TEMPLATE"].contains(&v)
                        })
                    {
                        return Err(invalid("Invalid tenant resource filter"));
                    }
                    rows.retain(|r| r["ResourceType"] == *v);
                }
                rows=rows.into_iter().map(|r|json!({"ResourceArn":r["ResourceArn"],"ResourceType":r["ResourceType"]})).collect();
                "TenantResources"
            } else {
                let value = required(input, "ResourceArn")?;
                resource(db, ctx, value)?;
                rows.retain(|r| r["ResourceArn"] == value);
                for row in &mut rows {
                    row.as_object_mut().unwrap().remove("ResourceType");
                }
                "ResourceTenants"
            };
            page(ctx, action, input, key, rows)
        }
        _ => Err(Error::unsupported(action)),
    }
}
fn filter(input: &Value) -> Result<&serde_json::Map<String, Value>, Error> {
    static EMPTY: std::sync::LazyLock<serde_json::Map<String, Value>> =
        std::sync::LazyLock::new(serde_json::Map::new);
    match input.get("Filter") {
        None => Ok(&EMPTY),
        Some(v) => v
            .as_object()
            .ok_or_else(|| invalid("Filter must be an object")),
    }
}
pub(super) fn sending(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    identity: &str,
    configuration: Option<&str>,
) -> Result<Option<Value>, Error> {
    let Some(n) = input.get("TenantName") else {
        return Ok(None);
    };
    let tenant = load(
        db,
        ctx,
        "tenant",
        n.as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Invalid TenantName"))?,
    )?;
    if tenant["SendingStatus"] == "DISABLED" {
        return Err(Error::new(
            "SendingPausedException",
            "Tenant sending is disabled",
        ));
    }
    let mut referenced = vec![arn(ctx, "identity", identity)];
    if let Some(n) = configuration {
        referenced.push(arn(ctx, "configuration-set", n));
    }
    let template = &input["Content"]["Template"];
    if let Some(n) = template["TemplateName"]
        .as_str()
        .or_else(|| input["Template"].as_str())
    {
        referenced.push(arn(ctx, "template", n));
    }
    if let Some(n) = template["TemplateArn"].as_str() {
        referenced.push(n.to_owned());
    }
    for value in referenced {
        if let Err(e) = load(db, ctx, "tenant-resource", &association(&tenant, &value)) {
            if e.code == "NotFoundException" {
                return Err(Error::new(
                    "NotFoundException",
                    "Sending resource is not associated with this tenant",
                ));
            }
            return Err(e);
        }
    }
    Ok(Some(tenant))
}

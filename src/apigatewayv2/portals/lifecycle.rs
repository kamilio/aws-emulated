use super::*;

fn choice<'a>(value: &'a Value, first: &str) -> Result<Option<&'a Value>, Error> {
    let object = value
        .as_object()
        .ok_or_else(|| invalid("Invalid configuration"))?;
    if object.len() != 1 {
        return Err(invalid("Specify exactly one configuration"));
    }
    if let Some(value) = object.get(first) {
        if !value.is_object() {
            return Err(invalid("Invalid configuration"));
        }
        Ok(Some(value))
    } else if object
        .get("none")
        .and_then(Value::as_object)
        .is_some_and(|v| v.is_empty())
    {
        Ok(None)
    } else {
        Err(invalid("Invalid configuration"))
    }
}

pub(super) fn validate(
    db: &Connection,
    ctx: &Context,
    value: &mut Value,
    input: &Value,
    create: bool,
) -> Result<(), Error> {
    if create {
        for field in ["authorization", "portalContent", "endpointConfiguration"] {
            if input.get(field).is_none() {
                return Err(invalid(&format!("Missing {field}")));
            }
        }
        value["publishStatus"] = json!("DISABLED");
        if input.get("includedPortalProductArns").is_none() {
            value["includedPortalProductArns"] = json!([]);
        }
    }
    if let Some(auth) = input.get("authorization") {
        if let Some(cognito) = choice(auth, "cognitoConfig")? {
            text_field(cognito, "appClientId", 1, 256, true)?;
            text_field(cognito, "userPoolArn", 20, 2048, true)?;
            text_field(cognito, "userPoolDomain", 20, 2048, true)?;
        }
    }
    if let Some(content) = input.get("portalContent") {
        text_field(content, "displayName", 3, 255, true)?;
        if content.get("description").is_some() {
            text_field(content, "description", 0, 1024, true)?;
        }
        let colors = &content["theme"]["customColors"];
        for field in [
            "accentColor",
            "backgroundColor",
            "errorValidationColor",
            "headerColor",
            "navigationColor",
            "textColor",
        ] {
            text_field(colors, field, 1, 16, true)?;
        }
    }
    if let Some(endpoint) = input.get("endpointConfiguration") {
        let custom = choice(endpoint, "acmManaged")?;
        let id = value["portalId"].as_str().unwrap_or_default();
        let mut endpoint = json!({
            "portalDefaultDomainName": format!("{id}.portal.{}.amazonaws.com", ctx.region),
            "portalDomainHostedZoneId": "Z2FDTNDATAQYW2"
        });
        if let Some(custom) = custom {
            text_field(custom, "certificateArn", 10, 2048, true)?;
            text_field(custom, "domainName", 3, 256, true)?;
            endpoint["certificateArn"] = custom["certificateArn"].clone();
            endpoint["domainName"] = custom["domainName"].clone();
        }
        value["endpointConfiguration"] = endpoint;
    }
    if let Some(products) = input.get("includedPortalProductArns") {
        let products = products
            .as_array()
            .ok_or_else(|| invalid("includedPortalProductArns must be an array"))?;
        for arn in products {
            let arn = arn
                .as_str()
                .ok_or_else(|| invalid("Invalid portal product ARN"))?;
            let id = arn.rsplit('/').next().unwrap_or_default();
            let product = super::load(db, ctx, "portalproducts", "", id)?;
            if product["portalProductArn"].as_str() != Some(arn) {
                return Err(invalid("Invalid portal product ARN"));
            }
        }
    }
    for (field, max) in [("logoUri", 1092), ("rumAppMonitorName", 255)] {
        if input.get(field).is_some() {
            text_field(input, field, 0, max, true)?;
        }
    }
    if input.get("logoUri").is_some() {
        value["portalContent"]["theme"]["logoLastUploaded"] = json!(now());
    }
    value.as_object_mut().unwrap().remove("logoUri");
    Ok(())
}

pub(super) fn action(value: &mut Value, input: &Value, action: &str) -> Result<(), Error> {
    match action {
        "preview" => {
            let domain = value["endpointConfiguration"]["portalDefaultDomainName"]
                .as_str()
                .unwrap_or_default();
            value["preview"] = json!({"previewStatus": "PREVIEW_READY", "previewUrl": format!("https://{domain}/preview")});
        }
        "publish" => {
            if input.get("description").is_some() {
                text_field(input, "description", 0, 1024, true)?;
            }
            value["publishStatus"] = json!("PUBLISHED");
            value["lastPublished"] = json!(now());
            value["lastPublishedDescription"] =
                input.get("description").cloned().unwrap_or(json!(""));
        }
        "disable" => value["publishStatus"] = json!("DISABLED"),
        _ => return Err(invalid("Unknown portal action")),
    }
    value.as_object_mut().unwrap().remove("statusException");
    Ok(())
}

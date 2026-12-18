//! Local API-key and Basic connections; credentials never leave the native mock.
use super::*;

pub(super) fn load(db: &Connection, ctx: &Context, n: &str) -> Result<Value, Error> {
    let raw: String = db.query_row(
        "SELECT document FROM eventbridge_connections WHERE account=?1 AND region=?2 AND name=?3",
        params![ctx.account, ctx.region, n], |r| r.get(0),
    ).optional()?.ok_or_else(missing)?;
    Ok(serde_json::from_str(&raw)?)
}

fn select(doc: &Value, fields: &[&str]) -> Value {
    Value::Object(
        fields
            .iter()
            .filter_map(|k| doc.get(*k).map(|v| ((*k).into(), v.clone())))
            .collect(),
    )
}

fn response(doc: &Value, create: bool) -> Value {
    let mut value = select(
        doc,
        &[
            "ConnectionArn",
            "ConnectionState",
            "CreationTime",
            "LastModifiedTime",
            "LastAuthorizedTime",
        ],
    );
    if create {
        value.as_object_mut().unwrap().remove("LastAuthorizedTime");
    }
    value
}

fn refresh(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    let state = if doc["ConnectionState"] == "AUTHORIZED" {
        "ACTIVE"
    } else {
        "INACTIVE"
    };
    db.execute("UPDATE eventbridge_api_destinations SET document=json_set(document,'$.ApiDestinationState',?4) WHERE account=?1 AND region=?2 AND json_extract(document,'$.ConnectionArn')=?3",
        params![ctx.account, ctx.region, doc["ConnectionArn"].as_str(), state])?;
    Ok(())
}

fn validate(doc: &Value) -> Result<(), Error> {
    if doc.get("KmsKeyIdentifier").is_some() {
        return Err(Error::unsupported(
            "Connection KMS encryption is not supported locally",
        ));
    }
    if doc.get("InvocationConnectivityParameters").is_some()
        || doc["AuthParameters"]
            .get("ConnectivityParameters")
            .is_some()
    {
        return Err(Error::unsupported(
            "Private connection authentication and connectivity are not supported locally",
        ));
    }
    let auth = &doc["AuthParameters"];
    let (kind, fields) = match required(doc, "AuthorizationType")? {
        "API_KEY" => ("ApiKeyAuthParameters", ["ApiKeyName", "ApiKeyValue"]),
        "BASIC" => ("BasicAuthParameters", ["Username", "Password"]),
        "OAUTH_CLIENT_CREDENTIALS" => {
            return Err(Error::unsupported(
                "OAuth connection authentication is not supported locally",
            ));
        }
        _ => return Err(invalid("Invalid AuthorizationType")),
    };
    if auth.get("OAuthParameters").is_some() {
        return Err(Error::unsupported(
            "OAuth connection authentication is not supported locally",
        ));
    }
    if !auth.is_object()
        || ["ApiKeyAuthParameters", "BasicAuthParameters"]
            .iter()
            .any(|k| *k != kind && auth.get(*k).is_some())
    {
        return Err(invalid("AuthParameters must match AuthorizationType"));
    }
    for field in fields {
        if doc["ConnectionState"] == "DEAUTHORIZED" && matches!(field, "Password" | "ApiKeyValue") {
            continue;
        }
        let value = required(&auth[kind], field)?;
        if value.len() > 512
            || value
                .chars()
                .any(|c| c.is_control() || (matches!(field, "Username" | "ApiKeyName") && c == ':'))
        {
            return Err(invalid(format!("Invalid {field}")));
        }
    }
    if let Some(description) = doc.get("Description") {
        if !description
            .as_str()
            .is_some_and(|s| s.chars().count() <= 512)
        {
            return Err(invalid("Invalid Description"));
        }
    }
    if let Some(http) = auth.get("InvocationHttpParameters") {
        if !http.is_object() {
            return Err(invalid("Invalid InvocationHttpParameters"));
        }
        for field in [
            "HeaderParameters",
            "QueryStringParameters",
            "BodyParameters",
        ] {
            if let Some(items) = http.get(field) {
                let items = items
                    .as_array()
                    .filter(|v| v.len() <= 100)
                    .ok_or_else(|| invalid("Invalid invocation parameters"))?;
                for item in items {
                    if !item.is_object()
                        || required(item, "Key").is_err()
                        || required(item, "Value").is_err()
                        || item.get("IsValueSecret").is_some_and(|v| !v.is_boolean())
                    {
                        return Err(invalid("Invalid invocation parameter"));
                    }
                    for key in ["Key", "Value"] {
                        if field != "BodyParameters"
                            && item[key]
                                .as_str()
                                .is_some_and(|s| s.len() > 512 || s.chars().any(|c| c.is_control()))
                        {
                            return Err(invalid("Invalid invocation parameter"));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListConnections" {
        let prefix = input
            .get("NamePrefix")
            .map(|v| v.as_str().ok_or_else(|| invalid("Invalid NamePrefix")))
            .transpose()?
            .unwrap_or("");
        if input.get("NamePrefix").is_some() {
            name(prefix, 64)?;
        }
        if let Some(state) = input.get("ConnectionState") {
            if !matches!(
                state.as_str(),
                Some(
                    "CREATING"
                        | "UPDATING"
                        | "DELETING"
                        | "AUTHORIZED"
                        | "DEAUTHORIZED"
                        | "AUTHORIZING"
                        | "DEAUTHORIZING"
                        | "ACTIVE"
                        | "FAILED_CONNECTIVITY"
                )
            ) {
                return Err(invalid("Invalid ConnectionState"));
            }
        }
        let mut stmt = db.prepare("SELECT document FROM eventbridge_connections WHERE account=?1 AND region=?2 ORDER BY name")?;
        let mut values = Vec::new();
        for row in stmt.query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))? {
            let doc: Value = serde_json::from_str(&row?)?;
            if doc["Name"].as_str().unwrap_or("").starts_with(prefix)
                && input
                    .get("ConnectionState")
                    .is_none_or(|s| *s == doc["ConnectionState"])
            {
                values.push(select(
                    &doc,
                    &[
                        "ConnectionArn",
                        "Name",
                        "ConnectionState",
                        "StateReason",
                        "AuthorizationType",
                        "CreationTime",
                        "LastModifiedTime",
                        "LastAuthorizedTime",
                    ],
                ));
            }
        }
        return page(ctx, action, input, values, "Connections");
    }
    let n = required(input, "Name")?;
    name(n, 64)?;
    let create = action == "CreateConnection";
    let mut doc = if create {
        if db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_connections WHERE account=?1 AND region=?2 AND name=?3)", params![ctx.account, ctx.region, n], |r| r.get::<_, bool>(0))? {
            return Err(Error::new("ResourceAlreadyExistsException", "Connection already exists"));
        }
        let id = uuid::Uuid::new_v4();
        json!({"Name":n,"ConnectionArn":arn(ctx,&format!("connection/{n}/{id}")),"SecretArn":format!("arn:{}:secretsmanager:{}:{}:secret:events!connection/{n}/{id}",ctx.partition(),ctx.region,ctx.account),"CreationTime":now()})
    } else {
        load(db, ctx, n)?
    };
    if matches!(action, "DescribeConnection" | "DeauthorizeConnection") {
        if let Some(auth) = doc["AuthParameters"].as_object_mut() {
            for (kind, secret) in [
                ("ApiKeyAuthParameters", "ApiKeyValue"),
                ("BasicAuthParameters", "Password"),
            ] {
                if let Some(params) = auth.get_mut(kind).and_then(Value::as_object_mut) {
                    params.remove(secret);
                }
            }
            if let Some(http) = auth
                .get_mut("InvocationHttpParameters")
                .and_then(Value::as_object_mut)
            {
                for items in http.values_mut().filter_map(Value::as_array_mut) {
                    for item in items {
                        if item["IsValueSecret"] == true {
                            item.as_object_mut().unwrap().remove("Value");
                        }
                    }
                }
            }
        }
        if action == "DescribeConnection" {
            return Ok(doc);
        }
    }
    if action == "DeleteConnection" {
        let referenced: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM eventbridge_api_destinations WHERE account=?1 AND region=?2 AND json_extract(document,'$.ConnectionArn')=?3)", params![ctx.account, ctx.region, doc["ConnectionArn"].as_str()], |r| r.get(0))?;
        if referenced {
            return Err(Error::new(
                "ResourceInUseException",
                "Connection is referenced by an API destination",
            ));
        }
        db.execute(
            "DELETE FROM eventbridge_connections WHERE account=?1 AND region=?2 AND name=?3",
            params![ctx.account, ctx.region, n],
        )?;
        doc["ConnectionState"] = json!("DELETING");
        return Ok(response(&doc, false));
    }
    if action == "DeauthorizeConnection" {
        doc["ConnectionState"] = json!("DEAUTHORIZED");
    } else {
        let changed_type = input
            .get("AuthorizationType")
            .is_some_and(|v| *v != doc["AuthorizationType"]);
        for field in [
            "Description",
            "AuthorizationType",
            "InvocationConnectivityParameters",
            "KmsKeyIdentifier",
        ] {
            if let Some(value) = input.get(field) {
                doc[field] = value.clone();
            }
        }
        if let Some(auth) = input.get("AuthParameters") {
            if !auth.is_object() {
                return Err(invalid("Invalid AuthParameters"));
            }
            if create || changed_type {
                doc["AuthParameters"] = auth.clone();
            } else {
                for (kind, value) in auth.as_object().unwrap() {
                    if let (Some(existing), Some(incoming)) = (
                        doc["AuthParameters"][kind].as_object_mut(),
                        value.as_object(),
                    ) {
                        existing.extend(incoming.clone());
                    } else {
                        doc["AuthParameters"][kind] = value.clone();
                    }
                }
            }
        }
        if create || input.get("AuthParameters").is_some() {
            doc["ConnectionState"] = json!("AUTHORIZED");
            doc["LastAuthorizedTime"] = json!(now());
        }
        validate(&doc)?;
    }
    doc["LastModifiedTime"] = json!(now());
    db.execute("INSERT INTO eventbridge_connections(account,region,name,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,name) DO UPDATE SET document=excluded.document", params![ctx.account, ctx.region, n, doc.to_string()])?;
    refresh(db, ctx, &doc)?;
    Ok(response(&doc, create))
}

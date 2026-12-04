use super::*;

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "ListOpenIDConnectProviders" {
        let mut statement = db.prepare(
            "SELECT arn FROM iam_oidc_providers WHERE account=?1 AND partition=?2 ORDER BY arn",
        )?;
        let values = statement
            .query_map(params![ctx.account, ctx.partition()], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(
            json!({"OpenIDConnectProviderList": values.into_iter().map(|arn| json!({"Arn":arn})).collect::<Vec<_>>()}),
        );
    }
    if action == "CreateOpenIDConnectProvider" {
        let url = required(input, "Url")?;
        let issuer = issuer(url)?;
        let arn = format!(
            "arn:{}:iam::{}:oidc-provider/{issuer}",
            ctx.partition(),
            ctx.account
        );
        if find(db, ctx, &arn)?.is_some() {
            return Err(iam_error(
                "EntityAlreadyExists",
                "The OpenID Connect provider already exists",
                StatusCode::CONFLICT,
            ));
        }
        let count: i64 = db.query_row(
            "SELECT COUNT(*) FROM iam_oidc_providers WHERE account=?1 AND partition=?2",
            params![ctx.account, ctx.partition()],
            |row| row.get(0),
        )?;
        if count >= 100 {
            return Err(iam_error(
                "LimitExceeded",
                "At most 100 OpenID Connect providers are allowed",
                StatusCode::CONFLICT,
            ));
        }
        let clients = clients(input)?;
        let thumbs = thumbprints(input, false)?;
        let tags = tags(input)?;
        let doc = json!({"Url":issuer,"Issuer":url,"ClientIDList":clients,"ThumbprintList":thumbs,"CreateDate":now(),"Tags":tags});
        db.execute(
            "INSERT INTO iam_oidc_providers(arn,account,partition,document) VALUES(?1,?2,?3,?4)",
            params![arn, ctx.account, ctx.partition(), doc.to_string()],
        )?;
        return Ok(json!({"OpenIDConnectProviderArn":arn,"Tags":tags}));
    }
    let arn = required(input, "OpenIDConnectProviderArn")?;
    let prefix = format!(
        "arn:{}:iam::{}:oidc-provider/",
        ctx.partition(),
        ctx.account
    );
    if !arn.starts_with(&prefix) || arn.len() == prefix.len() {
        return Err(invalid("Invalid OpenIDConnectProviderArn for this account"));
    }
    let mut doc = find(db, ctx, arn)?.ok_or_else(|| {
        iam_error(
            "NoSuchEntity",
            "The OpenID Connect provider does not exist",
            StatusCode::NOT_FOUND,
        )
    })?;
    match action {
        "GetWebIdentityProvider" => return Ok(doc),
        "GetOpenIDConnectProvider" => {
            // Local ports/IPv6 are allowed here, but a scheme-less authority with
            // colons cannot round-trip through Terraform's URL parser on import.
            if doc["Url"]
                .as_str()
                .unwrap_or_default()
                .split('/')
                .next()
                .is_some_and(|host| host.contains(':'))
            {
                doc["Url"] = doc["Issuer"].clone();
            }
            doc.as_object_mut().expect("provider").remove("Issuer");
            return Ok(doc);
        }
        "ListOpenIDConnectProviderTags" => {
            return page(
                "Tags",
                doc["Tags"].as_array().cloned().unwrap_or_default(),
                input,
            );
        }
        "DeleteOpenIDConnectProvider" => {
            db.execute("DELETE FROM iam_oidc_providers WHERE arn=?1", [arn])?;
            return Ok(json!({}));
        }
        "AddClientIDToOpenIDConnectProvider" => {
            let client = required(input, "ClientID")?;
            valid_client(client)?;
            let values = doc["ClientIDList"].as_array_mut().expect("client IDs");
            if !values.iter().any(|v| v == client) {
                if values.len() >= 100 {
                    return Err(iam_error(
                        "LimitExceeded",
                        "At most 100 client IDs are allowed",
                        StatusCode::CONFLICT,
                    ));
                }
                values.push(json!(client));
            }
        }
        "RemoveClientIDFromOpenIDConnectProvider" => {
            let client = required(input, "ClientID")?;
            valid_client(client)?;
            doc["ClientIDList"]
                .as_array_mut()
                .expect("client IDs")
                .retain(|v| v != client);
        }
        "UpdateOpenIDConnectProviderThumbprint" => {
            doc["ThumbprintList"] = json!(thumbprints(input, true)?)
        }
        "TagOpenIDConnectProvider" => {
            let new = tags(input)?;
            let values = doc["Tags"].as_array_mut().expect("tags");
            for tag in new.as_array().expect("tags") {
                values.retain(|old| old["Key"] != tag["Key"]);
                values.push(tag.clone());
            }
            if values.len() > 50 {
                return Err(invalid("At most 50 tags are allowed"));
            }
            values.sort_by(|a, b| a["Key"].as_str().cmp(&b["Key"].as_str()));
        }
        "UntagOpenIDConnectProvider" => {
            let keys = members(input, "TagKeys.member.")?;
            if keys.len() > 50
                || keys
                    .iter()
                    .any(|k| k.as_str().is_none_or(|k| k.is_empty() || k.len() > 128))
            {
                return Err(invalid("Invalid tag keys"));
            }
            doc["Tags"]
                .as_array_mut()
                .expect("tags")
                .retain(|tag| !keys.contains(&tag["Key"]));
        }
        _ => return Err(Error::unsupported(action)),
    }
    db.execute(
        "UPDATE iam_oidc_providers SET document=?2 WHERE arn=?1",
        params![arn, doc.to_string()],
    )?;
    Ok(json!({}))
}
pub(super) fn find(db: &Connection, ctx: &Context, arn: &str) -> Result<Option<Value>, Error> {
    let document: Option<String> = db
        .query_row(
            "SELECT document FROM iam_oidc_providers WHERE arn=?1 AND account=?2 AND partition=?3",
            params![arn, ctx.account, ctx.partition()],
            |row| row.get(0),
        )
        .optional()?;
    document
        .map(|s| serde_json::from_str(&s).map_err(Error::from))
        .transpose()
}
pub(super) fn issuer(value: &str) -> Result<&str, Error> {
    let url = url::Url::parse(value).map_err(|_| invalid("Invalid OpenID Connect provider URL"))?;
    let loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if value.len() > 255
        || value.chars().any(char::is_whitespace)
        || value.contains('\\')
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (url.scheme() != "https" && !(url.scheme() == "http" && loopback))
        || (url.port().is_some() && !loopback)
    {
        return Err(invalid(
            "Provider URL requires HTTPS with no credentials, port, query or fragment; loopback HTTP/ports are allowed locally",
        ));
    }
    value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("http://"))
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Invalid provider URL scheme"))
}
fn valid_client(value: &str) -> Result<(), Error> {
    if value.is_empty() || value.len() > 255 {
        return Err(invalid("Client ID must contain 1 to 255 bytes"));
    }
    Ok(())
}
fn clients(input: &Value) -> Result<Vec<Value>, Error> {
    let mut result = Vec::new();
    for value in members(input, "ClientIDList.member.")? {
        valid_client(value.as_str().ok_or_else(|| invalid("Invalid client ID"))?)?;
        if !result.contains(&value) {
            result.push(value);
        }
    }
    if result.len() > 100 {
        return Err(invalid("At most 100 client IDs are allowed"));
    }
    Ok(result)
}
fn thumbprints(input: &Value, required: bool) -> Result<Vec<Value>, Error> {
    let values = members(input, "ThumbprintList.member.")?;
    if values.len() > 5
        || (required && values.is_empty())
        || values.iter().any(|v| {
            v.as_str()
                .is_none_or(|s| s.len() != 40 || !s.bytes().all(|c| c.is_ascii_hexdigit()))
        })
    {
        return Err(invalid(
            "Thumbprints must contain one to five SHA-1 hex values",
        ));
    }
    Ok(values)
}

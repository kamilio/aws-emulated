use super::*;

pub(super) fn prefix(value: &Value) -> Result<&str, Error> {
    static PATTERN: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let value = value.as_str().ok_or_else(|| invalid("Invalid prefix"))?;
    if value.is_empty()
        || value.len() > 256
        || !PATTERN
            .get_or_init(|| {
                regex::Regex::new(r"^([a-z0-9]+(([.]|_|__|-+)[a-z0-9]+)*(/[a-z0-9]+(([.]|_|__|-+)[a-z0-9]+)*)*/?|ROOT)$")
                    .expect("template prefix pattern")
            })
            .is_match(value)
    {
        return Err(invalid("Invalid prefix"));
    }
    Ok(value)
}

pub(super) fn api(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DescribeRepositoryCreationTemplates" {
        let prefixes = input.get("prefixes");
        if let Some(prefixes) = prefixes {
            for value in prefixes
                .as_array()
                .ok_or_else(|| invalid("Invalid prefixes"))?
            {
                prefix(value)?;
            }
        }
        let mut statement = db.prepare("SELECT document FROM ecr_repository_templates WHERE account=?1 AND region=?2 ORDER BY prefix")?;
        let documents = statement
            .query_map(params![ctx.account, ctx.region], |row| {
                row.get::<_, String>(0)
            })?
            .map(|row| Ok(serde_json::from_str::<Value>(&row?)?))
            .collect::<Result<Vec<_>, Error>>()?;
        let documents = documents
            .into_iter()
            .filter(|document| {
                prefixes.is_none_or(|values| {
                    values
                        .as_array()
                        .expect("validated prefixes")
                        .contains(&document["prefix"])
                })
            })
            .collect();
        let mut result = page(ctx, action, input, json!(prefixes), documents, "prefix")?;
        result["repositoryCreationTemplates"] = result
            .as_object_mut()
            .expect("page")
            .remove("values")
            .expect("values");
        result["registryId"] = json!(ctx.account);
        return Ok(result);
    }
    let name = prefix(&input["prefix"])?;
    let existing: Option<String> = db.query_row(
        "SELECT document FROM ecr_repository_templates WHERE account=?1 AND region=?2 AND prefix=?3",
        params![ctx.account, ctx.region, name], |row| row.get(0),
    ).optional()?;
    let create = action == "CreateRepositoryCreationTemplate";
    if create && existing.is_some() {
        return Err(Error::new(
            "TemplateAlreadyExistsException",
            "Template already exists",
        ));
    }
    if !create && existing.is_none() {
        return Err(Error::new(
            "TemplateNotFoundException",
            "Template does not exist",
        ));
    }
    let mut document = match existing {
        Some(value) => serde_json::from_str(&value)?,
        None => {
            json!({"prefix":name,"createdAt":now(),"imageTagMutability":"MUTABLE","encryptionConfiguration":{"encryptionType":"AES256"},"resourceTags":[]})
        }
    };
    if action == "DeleteRepositoryCreationTemplate" {
        db.execute(
            "DELETE FROM ecr_repository_templates WHERE account=?1 AND region=?2 AND prefix=?3",
            params![ctx.account, ctx.region, name],
        )?;
        return Ok(json!({"registryId":ctx.account,"repositoryCreationTemplate":document}));
    }
    for field in ["repositoryPolicy", "lifecyclePolicy", "customRoleArn"] {
        if input.get(field).is_some() {
            return Err(Error::unsupported(&format!(
                "ECR repository creation template {field}"
            )));
        }
    }
    if let Some(description) = input.get("description") {
        if description
            .as_str()
            .is_none_or(|value| value.chars().count() > 256)
        {
            return Err(invalid("description must be at most 256 characters"));
        }
        document["description"] = description.clone();
    }
    if create || input.get("appliedFor").is_some() {
        let scenarios = input["appliedFor"]
            .as_array()
            .filter(|values| !values.is_empty())
            .ok_or_else(|| invalid("appliedFor must contain at least one scenario"))?;
        for (index, scenario) in scenarios.iter().enumerate() {
            if !matches!(
                scenario.as_str(),
                Some("PULL_THROUGH_CACHE" | "REPLICATION" | "CREATE_ON_PUSH")
            ) || scenarios[..index].contains(scenario)
            {
                return Err(invalid("Invalid or duplicate appliedFor scenario"));
            }
        }
        document["appliedFor"] = json!(scenarios);
    }
    if let Some(encryption) = input.get("encryptionConfiguration") {
        let kind = required(encryption, "encryptionType")?;
        if !matches!(kind, "AES256" | "KMS" | "KMS_DSSE") {
            return Err(invalid("Invalid encryptionType"));
        }
        if kind != "AES256" || encryption.get("kmsKey").is_some() {
            return Err(Error::unsupported("ECR template KMS encryption"));
        }
        document["encryptionConfiguration"] = json!({"encryptionType":"AES256"});
    }
    if let Some(values) = input.get("resourceTags") {
        let mut values = values.clone();
        // ECR tag values are optional, including in repository templates.
        for tag in values
            .as_array_mut()
            .ok_or_else(|| invalid("Invalid resourceTags"))?
        {
            if tag.is_object() && tag.get("Value").is_none() {
                tag["Value"] = json!("");
            }
        }
        tags(Some(&values))?;
        document["resourceTags"] = values;
    }
    if input.get("imageTagMutability").is_some()
        || input.get("imageTagMutabilityExclusionFilters").is_some()
    {
        let mut settings = document.clone();
        for field in ["imageTagMutability", "imageTagMutabilityExclusionFilters"] {
            if let Some(value) = input.get(field) {
                settings[field] = value.clone();
            }
        }
        if input
            .get("imageTagMutability")
            .is_some_and(|value| !value.is_string())
        {
            return Err(invalid("Invalid imageTagMutability"));
        }
        if input
            .get("imageTagMutability")
            .is_some_and(|value| value == "MUTABLE" || value == "IMMUTABLE")
            && input.get("imageTagMutabilityExclusionFilters").is_none()
        {
            settings
                .as_object_mut()
                .expect("settings")
                .remove("imageTagMutabilityExclusionFilters");
        }
        mutability(&settings, &mut document)?;
    }
    document["updatedAt"] = json!(now());
    db.execute("INSERT INTO ecr_repository_templates(account,region,prefix,document) VALUES(?1,?2,?3,?4) ON CONFLICT(account,region,prefix) DO UPDATE SET document=excluded.document", params![ctx.account,ctx.region,name,document.to_string()])?;
    Ok(json!({"registryId":ctx.account,"repositoryCreationTemplate":document}))
}

// The caller keeps creation and the first registry write in one transaction.
pub(super) fn on_push(db: &Connection, ctx: &Context, name: &str) -> Result<(i64, Value), Error> {
    for_event(db, ctx, name, "CREATE_ON_PUSH")
}

pub(super) fn for_event(
    db: &Connection,
    ctx: &Context,
    name: &str,
    event: &str,
) -> Result<(i64, Value), Error> {
    match repository(db, ctx, name) {
        Ok(repository) => return Ok(repository),
        Err(error) if error.code == "RepositoryNotFoundException" => {}
        Err(error) => return Err(error),
    }
    let mut statement = db.prepare("SELECT document FROM ecr_repository_templates WHERE account=?1 AND region=?2 ORDER BY length(prefix) DESC, prefix")?;
    let rows = statement.query_map(params![ctx.account, ctx.region], |row| {
        row.get::<_, String>(0)
    })?;
    let mut root = None;
    let mut selected = None;
    for row in rows {
        let template: Value = serde_json::from_str(&row?)?;
        let prefix = required(&template, "prefix")?;
        if prefix == "ROOT" {
            root = Some(template);
        } else if name.starts_with(&format!("{}/", prefix.trim_end_matches('/'))) {
            selected = Some(template);
            break;
        }
    }
    let Some(mut template) = selected.or(root).filter(|template| {
        template["appliedFor"]
            .as_array()
            .is_some_and(|values| values.iter().any(|v| v == event))
    }) else {
        if matches!(event, "REPLICATION" | "PULL_THROUGH_CACHE") {
            return create_repository(db, ctx, name, &json!({}));
        }
        return repository(db, ctx, name);
    };
    for field in ["repositoryPolicy", "lifecyclePolicy", "customRoleArn"] {
        if template.get(field).is_some() {
            return Err(Error::unsupported(&format!(
                "ECR repository creation template {field}"
            )));
        }
    }
    template["tags"] = template["resourceTags"].clone();
    create_repository(db, ctx, name, &template)
}

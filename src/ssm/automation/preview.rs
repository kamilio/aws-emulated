use super::*;

pub(super) fn get(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let id = required(input, "ExecutionPreviewId")?;
    let raw: String = db
        .query_row(
            "SELECT document FROM ssm_execution_previews WHERE account=?1 AND region=?2 AND id=?3",
            params![ctx.account, ctx.region, id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| Error::new("ResourceNotFoundException", "Execution preview not found"))?;
    Ok(serde_json::from_str(&raw)?)
}

fn impact(run: &Value, step: &Value) -> &'static str {
    match step["action"].as_str().unwrap_or_default() {
        "aws:sleep"
        | "aws:branch"
        | "aws:updateVariable"
        | "aws:approve"
        | "aws:assertAwsResourceProperty"
        | "aws:waitForAwsResourceProperty" => "NonMutating",
        "aws:changeInstanceState"
        | "aws:copyImage"
        | "aws:createImage"
        | "aws:createStack"
        | "aws:createTags"
        | "aws:deleteImage"
        | "aws:deleteStack"
        | "aws:runInstances" => "Mutating",
        "aws:executeAwsApi" => {
            let Ok(Value::String(api)) = inputs::resolve(run, &step["inputs"]["Api"]) else {
                return "Undetermined";
            };
            if api.contains("{{")
                || matches!(
                    api.as_str(),
                    "StartExecution"
                        | "StartSyncExecution"
                        | "StartAutomationExecution"
                        | "StartStateMachineExecution"
                )
            {
                return "Undetermined";
            }
            if ["Get", "List", "Describe", "Head", "Search", "Lookup"]
                .iter()
                .any(|p| api.starts_with(p))
            {
                "NonMutating"
            } else if [
                "Create",
                "Delete",
                "Update",
                "Modify",
                "Put",
                "Add",
                "Remove",
                "Start",
                "Stop",
                "Reboot",
                "Terminate",
                "Attach",
                "Detach",
                "Tag",
                "Untag",
                "Set",
            ]
            .iter()
            .any(|p| api.starts_with(p))
            {
                "Mutating"
            } else {
                "Undetermined"
            }
        }
        _ => "Undetermined",
    }
}

fn targets(automation: &Value) -> Result<Vec<Value>, Error> {
    let mut sets = Vec::new();
    if let Some(targets) = automation.get("Targets") {
        if automation.get("TargetMaps").is_some() {
            return Err(invalid("Targets and TargetMaps are mutually exclusive"));
        }
        let name = required(automation, "TargetParameterName")?;
        let target = &targets
            .as_array()
            .filter(|v| v.len() == 1)
            .ok_or_else(|| invalid("Expected one target"))?[0];
        if required(target, "Key")? != "ParameterValues" {
            return Err(Error::unsupported("Execution preview target discovery"));
        }
        let values = target["Values"]
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 50)
            .ok_or_else(|| invalid("Expected target values"))?;
        for value in values {
            sets.push(json!({(name):[value]}));
        }
    } else if let Some(maps) = automation.get("TargetMaps") {
        for map in maps
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 300)
            .ok_or_else(|| invalid("Invalid TargetMaps"))?
        {
            let fields = map
                .as_object()
                .filter(|m| !m.is_empty() && m.len() <= 20)
                .ok_or_else(|| invalid("Invalid target map"))?;
            let count = fields
                .values()
                .next()
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            if !(1..=25).contains(&count)
                || fields
                    .values()
                    .any(|v| v.as_array().is_none_or(|a| a.len() != count))
            {
                return Err(invalid("Target map lists must have equal nonzero lengths"));
            }
            for index in 0..count {
                let mut row = json!({});
                for (key, values) in fields {
                    row[key] = json!([values[index]]);
                }
                sets.push(row);
            }
        }
    }
    if let Some(base) = automation.get("Parameters") {
        let fields = base
            .as_object()
            .filter(|v| (1..=200).contains(&v.len()))
            .ok_or_else(|| invalid("Invalid Parameters"))?;
        if sets.iter().any(|set| {
            set.as_object()
                .unwrap()
                .keys()
                .any(|key| fields.contains_key(key))
        }) {
            return Err(invalid("Target parameter also supplied in Parameters"));
        }
    }
    Ok(sets)
}

pub(super) fn start(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let automation = &input["ExecutionInputs"]["Automation"];
    if input.get("ExecutionInputs").is_some() && !automation.is_object() {
        return Err(invalid("Expected Automation inputs"));
    }
    if automation.get("TargetLocationsURL").is_some() {
        return Err(Error::unsupported("Execution preview TargetLocationsURL"));
    }
    let mut accounts = BTreeSet::new();
    let mut regions = BTreeSet::new();
    if let Some(locations) = automation.get("TargetLocations") {
        for location in locations
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 100)
            .ok_or_else(|| invalid("Invalid TargetLocations"))?
        {
            if location.get("Targets").is_some()
                || location.get("IncludeChildOrganizationUnits").is_some()
                || location.get("ExcludeAccounts").is_some()
            {
                return Err(Error::unsupported(
                    "Nested targets and organization expansion",
                ));
            }
            for account in names(location, "Accounts", 50)? {
                if account.len() != 12 || !account.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid("Expected account IDs"));
                }
                accounts.insert(account);
            }
            regions.extend(names(location, "Regions", 50)?);
        }
        if regions.len() > 50 {
            return Err(invalid("Too many preview regions"));
        }
    } else {
        accounts.insert(ctx.account.clone());
        regions.insert(ctx.region.clone());
    }
    let sets = targets(automation)?;
    let mut request = json!({"DocumentName":required(input,"DocumentName")?});
    if let Some(version) = input.get("DocumentVersion") {
        request["DocumentVersion"] = version.clone();
    }
    let parameters = |set: Option<&Value>| {
        let mut values = automation
            .get("Parameters")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if let Some(target) = set {
            for (key, value) in target.as_object().unwrap() {
                values[key] = value.clone();
            }
        }
        values
    };
    request["Parameters"] = parameters(sets.first());
    let mut run = inputs::prepare(db, ctx, &request).map_err(|e| invalid(e.message))?;
    let mut effects: Vec<_> = run["_Book"]["mainSteps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| impact(&run, step))
        .collect();
    for set in sets.iter().skip(1) {
        run["Parameters"] = inputs::parameters(&run["_Book"], Some(&parameters(Some(set))))
            .map_err(|e| invalid(e.message))?;
        for (kind, step) in effects
            .iter_mut()
            .zip(run["_Book"]["mainSteps"].as_array().unwrap())
        {
            if *kind != impact(&run, step) {
                *kind = "Undetermined";
            }
        }
    }
    let mut counts = BTreeMap::new();
    for kind in effects {
        *counts.entry(kind).or_insert(0usize) += 1;
    }
    let mut preview = json!({"StepPreviews":counts,"Regions":regions,"TotalAccounts":accounts.len(),"TargetPreviews":[]});
    if !sets.is_empty() {
        let query = json!({"Name":run["DocumentName"],"DocumentVersion":run["DocumentVersion"]});
        let doc = documents::handle(db, ctx, "DescribeDocument", &query)?;
        let kind = doc["Document"]["TargetType"].as_str().unwrap_or("/");
        preview["TargetPreviews"] = json!([{"TargetType":kind,"Count":sets.len()}]);
    }
    let id = uuid::Uuid::new_v4().to_string();
    let result = json!({"ExecutionPreviewId":id,"Status":"Success","EndedAt":maintenance_windows::timestamp(),"ExecutionPreview":{"Automation":preview}});
    db.execute(
        "INSERT INTO ssm_execution_previews VALUES(?1,?2,?3,?4)",
        params![ctx.account, ctx.region, id, result.to_string()],
    )?;
    Ok(json!({"ExecutionPreviewId":id}))
}

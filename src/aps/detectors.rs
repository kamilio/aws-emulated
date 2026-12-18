use super::*;
mod validation;

pub(super) fn load(
    db: &Connection,
    ctx: &Context,
    id: &str,
    key: &str,
) -> Result<Option<Value>, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM aps_detectors WHERE account=?1 AND region=?2 AND workspace=?3 AND id=?4",params![ctx.account,ctx.region,id,key],|r|r.get(0)).optional()?;
    Ok(raw.map(|v| serde_json::from_str(&v)).transpose()?)
}

pub(super) fn save(
    db: &Connection,
    ctx: &Context,
    id: &str,
    key: &str,
    doc: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO aps_detectors VALUES(?1,?2,?3,?4,?5) ON CONFLICT(account,region,workspace,id) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,id,key,doc.to_string()])?;
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    let id = required(input, "workspaceId")?;
    workspace(db, ctx, id)?;
    with_receipt(db, ctx, action, input, input, || {
        let time = now();
        let mut doc = if action == "CreateAnomalyDetector" {
            let key = format!("ad-{}", uuid::Uuid::new_v4());
            json!({"anomalyDetectorId":key,"alias":required(input,"alias")?,
            "arn":arn(ctx,&format!("anomalydetector/{id}/{key}")),
            "status":{"statusCode":"ACTIVE"},"createdAt":time,"evaluationIntervalInSeconds":60,
            "tags":tags(input.get("tags"))?})
        } else {
            let key = required(input, "anomalyDetectorId")?;
            let current = load(db, ctx, id, key)?.ok_or_else(missing)?;
            match action {
                "DescribeAnomalyDetector" => return Ok(json!({"anomalyDetector":current})),
                "DeleteAnomalyDetector" => {
                    db.execute("DELETE FROM aps_detectors WHERE account=?1 AND region=?2 AND workspace=?3 AND id=?4",params![ctx.account,ctx.region,id,key])?;
                    return Ok(json!({}));
                }
                _ => current,
            }
        };
        doc["configuration"] = input["configuration"].clone();
        for field in ["evaluationIntervalInSeconds", "missingDataAction", "labels"] {
            if let Some(value) = input.get(field) {
                doc[field] = value.clone();
            }
        }
        validation::validate(&doc)?;
        let forest = doc["configuration"]["randomCutForest"]
            .as_object_mut()
            .unwrap();
        forest.entry("shingleSize").or_insert(json!(8));
        forest.entry("sampleSize").or_insert(json!(256));
        doc["modifiedAt"] = json!(time);
        save(db, ctx, id, required(&doc, "anomalyDetectorId")?, &doc)?;
        Ok(creation(&doc, "anomalyDetectorId"))
    })
}

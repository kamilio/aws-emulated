use super::*;
mod document;
mod instances;
fn missing_policy() -> Error {
    let mut e = Error::new("NoSuchTrafficPolicy", "Traffic policy version not found");
    e.status = StatusCode::NOT_FOUND;
    e
}
fn version(value: &str) -> Result<i64, Error> {
    value
        .parse::<i64>()
        .ok()
        .filter(|v| (1..=1000).contains(v))
        .ok_or_else(|| invalid("Version must be between 1 and 1000"))
}
fn number(input: &Value, key: &str) -> Result<i64, Error> {
    version(
        &input[key]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| input[key].to_string()),
    )
}
fn comment(input: &Value) -> Result<&str, Error> {
    let value = input["Comment"].as_str().unwrap_or("");
    if value.chars().count() > 1024 {
        return Err(invalid("Comment exceeds 1024 characters"));
    }
    Ok(value)
}
fn load_policy(db: &Connection, ctx: &Context, policy: &str, version: i64) -> Result<Value, Error> {
    let raw:Option<String>=db.query_row("SELECT document FROM route53_traffic_versions WHERE account=?1 AND policy=?2 AND version=?3",params![ctx.account,policy,version],|r|r.get(0)).optional()?;
    serde_json::from_str(&raw.ok_or_else(missing_policy)?).map_err(Into::into)
}
fn limit(q: &Value) -> Result<usize, Error> {
    let n = integer(q, "maxitems", 100, 100)?;
    if n == 0 {
        return Err(invalid("maxitems must be positive"));
    }
    Ok(n as usize)
}
fn policy_document(input: &Value, id: &str, name: &str, version: i64) -> Result<Value, Error> {
    let raw = required(input, "Document")?;
    let records = document::compile(raw, "traffic.invalid.", 60, "preview", "invalid.")?;
    Ok(
        json!({"Id":id,"Name":name,"Version":version,"Type":records[0]["Type"],"Document":raw,"Comment":comment(input)?}),
    )
}
fn insert_version(db: &Connection, ctx: &Context, doc: &Value) -> Result<(), Error> {
    db.execute(
        "INSERT INTO route53_traffic_versions(account,policy,version,document) VALUES(?1,?2,?3,?4)",
        params![
            ctx.account,
            text(doc, "Id"),
            doc["Version"].as_i64(),
            doc.to_string()
        ],
    )?;
    Ok(())
}
pub(super) fn dispatch(
    db: &Connection,
    ctx: &Context,
    method: &Method,
    p: &[&str],
    q: &Value,
    input: &Value,
) -> Result<(StatusCode, &'static str, Value), Error> {
    let mut status = StatusCode::OK;
    let (action, value) = match (method.as_str(), p) {
        ("POST", ["trafficpolicy"]) => {
            let name = required(input, "Name")?;
            if name.chars().count() > 512 {
                return Err(invalid("Name exceeds 512 characters"));
            }
            let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM route53_traffic_policies WHERE account=?1 AND name=?2)",params![ctx.account,name],|r|r.get(0))?;
            if exists {
                return Err(Error::new(
                    "TrafficPolicyAlreadyExists",
                    "A traffic policy with that name exists",
                ));
            }
            delegation::check_limit(db, ctx, "MAX_TRAFFIC_POLICIES_BY_OWNER")?;
            let id = uuid::Uuid::new_v4().to_string();
            let doc = policy_document(input, &id, name, 1)?;
            db.execute(
                "INSERT INTO route53_traffic_policies(account,id,name,sequence) VALUES(?1,?2,?3,1)",
                params![ctx.account, id, name],
            )?;
            insert_version(db, ctx, &doc)?;
            status = StatusCode::CREATED;
            ("CreateTrafficPolicy", json!({"TrafficPolicy":doc}))
        }
        ("POST", ["trafficpolicy", id]) => {
            let row: Option<(String, i64)> = db
                .query_row(
                    "SELECT name,sequence FROM route53_traffic_policies WHERE account=?1 AND id=?2",
                    params![ctx.account, id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let (name, sequence) = row.ok_or_else(missing_policy)?;
            if sequence >= 1000 {
                return Err(Error::new(
                    "TooManyTrafficPolicyVersionsForCurrentPolicy",
                    "Traffic policies support at most 1000 versions",
                ));
            }
            let doc = policy_document(input, id, &name, sequence + 1)?;
            db.execute(
                "UPDATE route53_traffic_policies SET sequence=?3 WHERE account=?1 AND id=?2",
                params![ctx.account, id, sequence + 1],
            )?;
            insert_version(db, ctx, &doc)?;
            status = StatusCode::CREATED;
            ("CreateTrafficPolicyVersion", json!({"TrafficPolicy":doc}))
        }
        ("GET" | "POST" | "DELETE", ["trafficpolicy", id, requested]) => {
            let version = version(requested)?;
            let mut doc = load_policy(db, ctx, id, version)?;
            if *method == Method::DELETE {
                let used:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM route53_traffic_instances WHERE account=?1 AND policy=?2 AND version=?3)",params![ctx.account,id,version],|r|r.get(0))?;
                if used {
                    return Err(Error::new(
                        "TrafficPolicyInUse",
                        "Delete or update instances that use this version first",
                    ));
                }
                db.execute("DELETE FROM route53_traffic_versions WHERE account=?1 AND policy=?2 AND version=?3",params![ctx.account,id,version])?;
                db.execute("DELETE FROM route53_traffic_policies WHERE account=?1 AND id=?2 AND NOT EXISTS(SELECT 1 FROM route53_traffic_versions WHERE account=?1 AND policy=?2)",params![ctx.account,id])?;
                ("DeleteTrafficPolicy", json!({}))
            } else {
                if *method == Method::POST {
                    doc["Comment"] = json!(comment(input)?);
                    db.execute("UPDATE route53_traffic_versions SET document=?4 WHERE account=?1 AND policy=?2 AND version=?3",params![ctx.account,id,version,doc.to_string()])?;
                }
                (
                    if *method == Method::POST {
                        "UpdateTrafficPolicyComment"
                    } else {
                        "GetTrafficPolicy"
                    },
                    json!({"TrafficPolicy":doc}),
                )
            }
        }
        ("GET", ["trafficpolicies"]) => {
            let marker = text(q, "trafficpolicyid");
            let start: i64 = if marker.is_empty() {
                0
            } else {
                db.query_row(
                    "SELECT rowid FROM route53_traffic_policies WHERE account=?1 AND id=?2",
                    params![ctx.account, marker],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or_else(|| invalid("Invalid trafficpolicyid marker"))?
            };
            let max = limit(q)?;
            let mut stmt=db.prepare("SELECT p.id,p.name,v.version,v.document,(SELECT count(*) FROM route53_traffic_versions c WHERE c.account=p.account AND c.policy=p.id) FROM route53_traffic_policies p JOIN route53_traffic_versions v ON v.account=p.account AND v.policy=p.id AND v.version=(SELECT max(version) FROM route53_traffic_versions latest WHERE latest.account=p.account AND latest.policy=p.id) WHERE p.account=?1 AND p.rowid>=?2 ORDER BY p.rowid LIMIT ?3")?;
            let mut values = stmt.query_map(params![ctx.account,start,(max+1) as i64],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,i64>(2)?,r.get::<_,String>(3)?,r.get::<_,i64>(4)?)))?.map(|row| {
                let (id,name,latest,raw,count)=row?;
                let doc:Value=serde_json::from_str(&raw)?;
                Ok(json!({"Id":id,"Name":name,"Type":doc["Type"],"LatestVersion":latest,"TrafficPolicyCount":count}))
            }).collect::<Result<Vec<_>,Error>>()?;
            let marker = values
                .get(max)
                .map(|v| text(v, "Id").to_owned())
                .unwrap_or_default();
            let more = values.len() > max;
            values.truncate(max);
            (
                "ListTrafficPolicies",
                json!({"TrafficPolicySummaries":values,"IsTruncated":more,"TrafficPolicyIdMarker":marker,"MaxItems":max.to_string()}),
            )
        }
        ("GET", ["trafficpolicies", id, "versions"]) => {
            let exists: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM route53_traffic_policies WHERE account=?1 AND id=?2)",
                params![ctx.account, id],
                |r| r.get(0),
            )?;
            if !exists {
                return Err(missing_policy());
            }
            let start = q["trafficpolicyversion"]
                .as_str()
                .map(version)
                .transpose()?
                .unwrap_or(1);
            let max = limit(q)?;
            let mut stmt=db.prepare("SELECT document FROM route53_traffic_versions WHERE account=?1 AND policy=?2 AND version>=?3 ORDER BY version LIMIT ?4")?;
            let mut values = stmt
                .query_map(params![ctx.account, id, start, (max + 1) as i64], |r| {
                    r.get::<_, String>(0)
                })?
                .map(|v| Ok(serde_json::from_str::<Value>(&v?)?))
                .collect::<Result<Vec<_>, Error>>()?;
            let marker = values
                .get(max)
                .map(|v| v["Version"].to_string())
                .unwrap_or_default();
            let more = values.len() > max;
            values.truncate(max);
            (
                "ListTrafficPolicyVersions",
                json!({"TrafficPolicies":values,"IsTruncated":more,"TrafficPolicyVersionMarker":marker,"MaxItems":max.to_string()}),
            )
        }
        _ => return instances::dispatch(db, ctx, method, p, q, input),
    };
    Ok((status, action, value))
}

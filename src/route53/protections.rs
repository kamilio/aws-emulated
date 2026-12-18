use super::*;
use control::sort_name;

fn valid_type(kind: &str) -> bool {
    matches!(
        kind,
        "SOA"
            | "A"
            | "TXT"
            | "NS"
            | "CNAME"
            | "MX"
            | "NAPTR"
            | "PTR"
            | "SRV"
            | "SPF"
            | "AAAA"
            | "CAA"
            | "DS"
            | "TLSA"
            | "SSHFP"
            | "SVCB"
            | "HTTPS"
    )
}

pub(super) fn update(
    db: &Connection,
    ctx: &Context,
    identifier: &str,
    input: &Value,
    create: bool,
) -> Result<(), Error> {
    let (zone, _) = load(db, ctx, identifier)?;
    let apex = required(&zone, "Name")?;
    let suffix = format!(".{apex}");
    let entries = input["Protections"]
        .as_array()
        .filter(|v| (1..=100).contains(&v.len()))
        .ok_or_else(|| invalid("Specify 1 to 100 protections"))?;
    let mut batch = BTreeMap::new();
    let mut errors = Vec::new();
    for entry in entries {
        let raw = text(entry, "RecordName");
        let kind = text(entry, "RecordType");
        let comment = entry.get("Comment").and_then(Value::as_str);
        if let Ok(name) = dns_name(raw)
            && (name == apex || name.ends_with(&suffix))
            && valid_type(kind)
            && comment.is_none_or(|v| create && v.chars().count() <= 256)
            && batch.insert((name, kind), comment).is_none()
        {
            continue;
        }
        errors.push(json!({"RecordName":raw,"RecordType":kind,"Code":"InvalidInput","Message":"Invalid or duplicate protection"}));
    }
    // AWS reports invalid entries before checking for existing protections.
    let valid = errors.is_empty();
    if valid {
        let mut exists = db.prepare_cached("SELECT EXISTS(SELECT 1 FROM route53_protections WHERE zone=?1 AND name=?2 AND kind=?3)")?;
        for (name, kind) in batch.keys() {
            if exists.query_row(params![identifier, name, kind], |r| r.get::<_, bool>(0))? == create
            {
                let (code, message) = if create {
                    ("ProtectionAlreadyExists", "Protection already exists")
                } else {
                    ("ProtectionNotFound", "Protection does not exist")
                };
                errors.push(
                    json!({"RecordName":name,"RecordType":kind,"Code":code,"Message":message}),
                );
            }
        }
    }
    if !errors.is_empty() {
        let mut failure = Error::new(
            "InvalidResourceRecordSetProtectionBatch",
            "No record set protections were changed",
        );
        if valid && create && errors.len() == entries.len() {
            failure.code = "ProtectionAlreadyExists".into();
            failure.status = StatusCode::CONFLICT;
        }
        failure
            .details
            .insert("Errors".into(), Value::Array(errors));
        return Err(failure);
    }
    if create {
        let count: i64 = db.query_row(
            "SELECT count(*) FROM route53_protections WHERE zone=?1",
            [identifier],
            |r| r.get(0),
        )?;
        if count + batch.len() as i64 > 10_000 {
            return Err(Error::new(
                "LimitsExceeded",
                "Maximum of 10000 protections per hosted zone",
            ));
        }
        let mut insert = db.prepare_cached("INSERT INTO route53_protections(zone,name,kind,sort_name,comment) VALUES(?1,?2,?3,?4,?5)")?;
        for ((name, kind), comment) in batch {
            insert.execute(params![identifier, name, kind, sort_name(&name), comment])?;
        }
    } else {
        let mut delete = db.prepare_cached(
            "DELETE FROM route53_protections WHERE zone=?1 AND name=?2 AND kind=?3",
        )?;
        for (name, kind) in batch.keys() {
            delete.execute(params![identifier, name, kind])?;
        }
    }
    Ok(())
}

pub(super) fn page(
    db: &Connection,
    ctx: &Context,
    identifier: &str,
    query: &Value,
) -> Result<Value, Error> {
    load(db, ctx, identifier)?;
    let max = query["maxresults"]
        .as_str()
        .unwrap_or("300")
        .parse::<usize>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid("Invalid MaxResults"))?
        .min(300);
    let (start, kind) = if let Some(token) = query["nexttoken"].as_str() {
        let bad = || {
            Error::new(
                "InvalidPaginationToken",
                "Invalid record set protection token",
            )
        };
        let (zone, name, kind): (String, String, String) =
            serde_json::from_str(token).map_err(|_| bad())?;
        if zone != identifier || name.is_empty() || !valid_type(&kind) {
            return Err(bad());
        }
        (name, kind)
    } else {
        let kind = text(query, "type");
        if query.get("type").is_some() && (!valid_type(kind) || query.get("name").is_none()) {
            return Err(invalid("Specify a record name and valid type"));
        }
        let name = query["name"]
            .as_str()
            .map(dns_name)
            .transpose()?
            .map(|s| sort_name(&s))
            .unwrap_or_default();
        (name, kind.to_owned())
    };
    let mut statement = db.prepare_cached("SELECT name,kind,comment,sort_name FROM route53_protections WHERE zone=?1 AND (sort_name,kind)>=(?2,?3) ORDER BY sort_name,kind LIMIT ?4")?;
    let mut rows = statement.query(params![identifier, start, kind, max as i64 + 1])?;
    let mut result = json!({});
    let mut items = Vec::new();
    while let Some(row) = rows.next()? {
        let kind: String = row.get(1)?;
        if items.len() == max {
            result["NextToken"] = json!(serde_json::to_string(&(
                identifier,
                row.get::<_, String>(3)?,
                kind
            ))?);
            break;
        }
        let mut item = json!({"RecordName":row.get::<_,String>(0)?,"RecordType":kind});
        if let Some(comment) = row.get::<_, Option<String>>(2)? {
            item["Comment"] = json!(comment);
        }
        items.push(item);
    }
    result["ResourceRecordSetProtections"] = Value::Array(items);
    Ok(result)
}

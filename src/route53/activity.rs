use super::*;

pub(super) fn observe(db: &Connection, zone: &str, record: &Value, ttl: u32) -> Result<(), Error> {
    let now = chrono::Utc::now().timestamp();
    let changed = db
        .prepare_cached(
            "INSERT INTO route53_activity(zone,name,kind,identifier,expires) VALUES(?1,?2,?3,?4,?5)
         ON CONFLICT(zone,name,kind,identifier) DO UPDATE SET expires=excluded.expires
         WHERE route53_activity.expires<excluded.expires",
        )?
        .execute(params![
            zone,
            text(record, "Name"),
            text(record, "Type"),
            text(record, "SetIdentifier"),
            now + (900 + i64::from(ttl)).min(3600),
        ])?;
    if changed != 0 {
        db.prepare_cached("DELETE FROM route53_activity WHERE zone=?1 AND expires<=?2")?
            .execute(params![zone, now])?;
    }
    Ok(())
}

fn covers(deleted: &Value, remaining: &Value) -> bool {
    // An update to a member's values leaves the member available to its clients.
    if deleted["SetIdentifier"] == remaining["SetIdentifier"] {
        return true;
    }
    if let Some(location) = deleted.get("GeoLocation") {
        let Some(other) = remaining.get("GeoLocation") else {
            return false;
        };
        if location == other {
            return true;
        }
        if location["CountryCode"] == "*" {
            return false;
        }
        if other["CountryCode"] == "*" {
            return true;
        }
        if location.get("ContinentCode").is_some() {
            return false;
        }
        let origin = geo::Origin::new(
            text(location, "CountryCode"),
            text(location, "SubdivisionCode"),
        );
        let rank = origin.rank(other);
        return rank > 0 && rank < origin.rank(location);
    }
    if let Some(location) = deleted.get("CidrRoutingConfig") {
        let other = &remaining["CidrRoutingConfig"];
        return location["CollectionId"] == other["CollectionId"]
            && (location == other
                || (location["LocationName"] != "*" && other["LocationName"] == "*"));
    }
    true
}

fn active(db: &Connection, zone: &str, record: &Value, now: i64) -> bool {
    // Activity is advisory: unavailable activity data must not reject a change.
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM route53_activity
         WHERE zone=?1 AND name=?2 AND kind=?3 AND identifier=?4 AND expires>?5)",
        params![
            zone,
            text(record, "Name"),
            text(record, "Type"),
            text(record, "SetIdentifier"),
            now
        ],
        |row| row.get(0),
    )
    .unwrap_or(false)
}

fn active_child(db: &Connection, record: &Value, now: i64) -> Result<bool, Error> {
    let mut stmt = db.prepare(
        "SELECT id,internal FROM route53_zones
         WHERE name=?1 AND json_extract(document,'$.Config.PrivateZone')=0",
    )?;
    let servers = list(record, "ResourceRecords");
    for row in stmt.query_map([text(record, "Name")], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })? {
        let (zone, raw) = row?;
        let internal: Value = serde_json::from_str(&raw)?;
        let authoritative = list(&internal["DelegationSet"], "NameServers");
        if !servers.iter().any(|server| {
            authoritative.iter().any(|ns| {
                text(server, "Value")
                    .trim_end_matches('.')
                    .eq_ignore_ascii_case(ns.as_str().unwrap_or_default().trim_end_matches('.'))
            })
        }) {
            continue;
        }
        if db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM route53_activity WHERE zone=?1 AND expires>?2)",
                params![zone, now],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn validate(db: &Connection, zone: &Value, changes: &[Value]) -> Result<(), Error> {
    let record_check = guardrails::enabled(zone, "ACTIVE_RECORD_CHECK");
    let delegation_check = guardrails::enabled(zone, "ACTIVE_DELEGATION_CHECK");
    if !record_check && !delegation_check {
        return Ok(());
    }
    let zone_id = id(text(zone, "Id"));
    let now = chrono::Utc::now().timestamp();
    let mut remaining =
        db.prepare("SELECT document FROM route53_records WHERE zone=?1 AND name=?2 AND kind=?3")?;
    for change in changes.iter().filter(|change| change["Action"] == "DELETE") {
        let record = &change["ResourceRecordSet"];
        let ns = record["Type"] == "NS";
        if (ns && (!delegation_check || record["Name"] == zone["Name"])) || (!ns && !record_check) {
            continue;
        }
        let rows = remaining.query_map(
            params![zone_id, text(record, "Name"), text(record, "Type")],
            |row| row.get::<_, String>(0),
        )?;
        let mut covered = false;
        for row in rows {
            let other: Value = serde_json::from_str(&row?)?;
            if ns || covers(record, &other) {
                covered = true;
                break;
            }
        }
        if covered {
            continue;
        }
        if active(db, zone_id, record, now) || (ns && active_child(db, record, now)?) {
            let guardrail = if ns {
                "ACTIVE_DELEGATION_CHECK"
            } else {
                "ACTIVE_RECORD_CHECK"
            };
            return Err(Error::new(
                "InvalidChangeBatch",
                format!(
                    "{guardrail}: {} {} is still in use. Keep a record that answers its clients, wait for query activity to expire, or disable this guardrail before deleting it.",
                    text(record, "Name"),
                    text(record, "Type"),
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_fallback_must_cover_the_deleted_members_clients() {
        let country = json!({"SetIdentifier":"us", "GeoLocation":{"CountryCode":"US"}});
        let continent = json!({"SetIdentifier":"na", "GeoLocation":{"ContinentCode":"NA"}});
        let europe = json!({"SetIdentifier":"eu", "GeoLocation":{"ContinentCode":"EU"}});
        let default = json!({"SetIdentifier":"default", "GeoLocation":{"CountryCode":"*"}});
        assert!(covers(&country, &continent));
        assert!(!covers(&country, &europe));
        assert!(!covers(&continent, &country));
        assert!(covers(&continent, &default));
        assert!(!covers(&default, &continent));
        let state = json!({"SetIdentifier":"ca", "GeoLocation":{"CountryCode":"US","SubdivisionCode":"CA"}});
        assert!(covers(&state, &country));
        assert!(!covers(&country, &state));
        let subnet = json!({"SetIdentifier":"subnet", "CidrRoutingConfig":{"CollectionId":"c1","LocationName":"office"}});
        let default = json!({"SetIdentifier":"default", "CidrRoutingConfig":{"CollectionId":"c1","LocationName":"*"}});
        let unrelated = json!({"SetIdentifier":"unrelated", "CidrRoutingConfig":{"CollectionId":"c2","LocationName":"*"}});
        assert!(covers(&subnet, &default));
        assert!(!covers(&subnet, &unrelated));
        assert!(!covers(&default, &subnet));
        assert!(covers(
            &json!({"SetIdentifier":"first","Weight":1}),
            &json!({"SetIdentifier":"second","Weight":1})
        ));
    }

    #[test]
    fn activity_is_per_member_expires_and_caps_long_ttls() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE route53_activity(zone TEXT,name TEXT,kind TEXT,identifier TEXT,expires INTEGER,PRIMARY KEY(zone,name,kind,identifier));").unwrap();
        let record = json!({"Name":"api.example.com.","Type":"A","SetIdentifier":"primary"});
        let before = chrono::Utc::now().timestamp();
        observe(&db, "zone", &record, 60).unwrap();
        let expires: i64 = db
            .query_row("SELECT expires FROM route53_activity", [], |row| row.get(0))
            .unwrap();
        assert!(expires >= before + 960);
        assert!(expires <= chrono::Utc::now().timestamp() + 960);
        assert!(active(&db, "zone", &record, before));
        assert!(!active(&db, "zone", &record, expires));
        assert!(!active(
            &db,
            "zone",
            &json!({"Name":"api.example.com.","Type":"A","SetIdentifier":"secondary"}),
            before
        ));
        observe(&db, "zone", &record, u32::MAX).unwrap();
        let expires: i64 = db
            .query_row("SELECT expires FROM route53_activity", [], |row| row.get(0))
            .unwrap();
        assert!(expires >= before + 3600);
        assert!(expires <= chrono::Utc::now().timestamp() + 3600);
        db.execute_batch("DROP TABLE route53_activity").unwrap();
        assert!(!active(&db, "zone", &record, before));
    }
}

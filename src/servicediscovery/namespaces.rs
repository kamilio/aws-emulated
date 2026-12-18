use super::*;

fn kind(action: &str) -> &str {
    if action.contains("PrivateDns") {
        "DNS_PRIVATE"
    } else if action.contains("PublicDns") {
        "DNS_PUBLIC"
    } else {
        "HTTP"
    }
}
fn ttl(input: &Value) -> Result<Option<u64>, Error> {
    input
        .pointer("/Properties/DnsProperties/SOA/TTL")
        .map(|v| {
            v.as_u64()
                .filter(|v| *v <= 2147483647)
                .ok_or_else(|| invalid("Invalid SOA TTL"))
        })
        .transpose()
}
pub(super) fn handle(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    match action {
        "CreateHttpNamespace" | "CreatePrivateDnsNamespace" | "CreatePublicDnsNamespace" => {
            let kind = kind(action);
            let name = required(input, "Name")?;
            if name.chars().count() > 1024 || name.chars().any(char::is_control) {
                return Err(invalid("Invalid namespace name"));
            }
            let name = if kind == "HTTP" {
                if name.starts_with("arn:") || !name.bytes().all(|b| (33..=126).contains(&b)) {
                    return Err(invalid(
                        "HTTP namespace names require printable ASCII without spaces or an ARN prefix",
                    ));
                }
                name.to_owned()
            } else {
                use std::str::FromStr;
                let parsed = hickory_proto::rr::Name::from_str(name)
                    .map_err(|_| invalid("Invalid DNS namespace name"))?;
                if parsed.is_root() || name.contains('*') {
                    return Err(invalid("Invalid DNS namespace name"));
                }
                parsed
                    .to_lowercase()
                    .to_ascii()
                    .trim_end_matches('.')
                    .to_owned()
            };
            let existing:Option<String>=db.query_row("SELECT id FROM discovery_namespaces WHERE account=?1 AND region=?2 AND name=?3",params![ctx.account,ctx.region,name],|r|r.get(0)).optional()?;
            if let Some(id) = existing {
                let mut e = Error::new(
                    "NamespaceAlreadyExists",
                    "A namespace with this name already exists",
                );
                e.details.insert("NamespaceId".into(), json!(id));
                return Err(e);
            }
            let count: i64 = db.query_row(
                "SELECT count(*) FROM discovery_namespaces WHERE account=?1 AND region=?2",
                params![ctx.account, ctx.region],
                |row| row.get(0),
            )?;
            if count >= 50 {
                return Err(Error::new("ResourceLimitExceeded", "Regional limit of 50 namespaces reached"));
            }
            let id = identifier("ns");
            let token = input["CreatorRequestId"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let mut doc = json!({"Id":id,"Arn":arn(ctx,"namespace",&id),"ResourceOwner":ctx.account,"Name":name,"Type":kind,"CreateDate":now(),"CreatorRequestId":token,"Properties":{"HttpProperties":{"HttpName":name}}});
            description(input, &mut doc)?;
            let tags = tags(&input["Tags"])?;
            let zone = if kind != "HTTP" {
                let ttl = ttl(input)?.unwrap_or(900);
                let vpc = if kind == "DNS_PRIVATE" {
                    Some(required(input, "Vpc")?)
                } else {
                    None
                };
                doc["Properties"]["DnsProperties"] = json!({"SOA":{"TTL":ttl}});
                #[cfg(feature = "route53")]
                {
                    let zone = crate::route53::cloudmap::create_zone(
                        db,
                        ctx,
                        required(&doc, "Arn")?,
                        &name,
                        vpc,
                        ttl,
                        None,
                    )?;
                    doc["Properties"]["DnsProperties"]["HostedZoneId"] = json!(zone);
                    Some(zone)
                }
                #[cfg(not(feature = "route53"))]
                {
                    let _ = vpc;
                    None::<String>
                }
            } else {
                None
            };
            db.execute("INSERT INTO discovery_namespaces(id,account,region,name,document,tags,zone) VALUES(?1,?2,?3,?4,?5,?6,?7)",params![id,ctx.account,ctx.region,name,doc.to_string(),tags.to_string(),zone])?;
            #[cfg(not(feature = "route53"))]
            if kind != "HTTP" {
                db.execute("INSERT INTO discovery_remote_namespaces(namespace,vpc,revision) VALUES(?1,?2,0)", params![id,if kind == "DNS_PRIVATE" { input["Vpc"].as_str() } else { None }])?;
            }
            operation(db, ctx, "CREATE_NAMESPACE", json!({"NAMESPACE":id}))
        }
        "GetNamespace" => Ok(json!({"Namespace":namespace(db,ctx,required(input,"Id")?)?})),
        "DeleteNamespace" => {
            let doc = namespace(db, ctx, required(input, "Id")?)?;
            if doc["ServiceCount"] != 0 {
                return Err(Error::new(
                    "ResourceInUse",
                    "Delete services before deleting the namespace",
                ));
            }
            let id = required(&doc, "Id")?;
            if doc["Type"] == "HTTP" || !remote::is_remote(db, id)? {
                if let Some(zone) = doc["Properties"]["DnsProperties"]["HostedZoneId"].as_str() {
                    #[cfg(feature = "route53")]
                    crate::route53::cloudmap::delete_zone(db, ctx, zone, required(&doc, "Arn")?)?;
                    #[cfg(not(feature = "route53"))]
                    {
                        let _ = zone;
                        return Err(Error::new(
                            "ServiceDisabled",
                            "Restore Route 53 to delete this locally owned namespace",
                        ));
                    }
                }
                db.execute("DELETE FROM discovery_namespaces WHERE id=?1", [id])?;
            }
            operation(db, ctx, "DELETE_NAMESPACE", json!({"NAMESPACE":id}))
        }
        "UpdateHttpNamespace" | "UpdatePrivateDnsNamespace" | "UpdatePublicDnsNamespace" => {
            let mut doc = namespace(db, ctx, required(input, "Id")?)?;
            if doc["Type"] != kind(action) {
                return Err(invalid(
                    "Namespace type does not match the update operation",
                ));
            }
            let update = input
                .get("Namespace")
                .filter(|v| v.is_object())
                .ok_or_else(|| invalid("Namespace update is required"))?;
            description(update, &mut doc)?;
            if let Some(ttl) = ttl(update)? {
                let zone = required(&doc["Properties"]["DnsProperties"], "HostedZoneId")?;
                if !remote::is_remote(db, required(&doc, "Id")?)? {
                    #[cfg(feature = "route53")]
                    crate::route53::cloudmap::update_soa(
                        db,
                        ctx,
                        zone,
                        required(&doc, "Arn")?,
                        ttl,
                    )?;
                    #[cfg(not(feature = "route53"))]
                    {
                        let _ = zone;
                        return Err(Error::new(
                            "ServiceDisabled",
                            "Restore Route 53 to update this locally owned namespace",
                        ));
                    }
                }
                doc["Properties"]["DnsProperties"]["SOA"]["TTL"] = json!(ttl);
            }
            let id = required(&doc, "Id")?;
            db.execute(
                "UPDATE discovery_namespaces SET document=?2 WHERE id=?1",
                params![id, doc.to_string()],
            )?;
            operation(db, ctx, "UPDATE_NAMESPACE", json!({"NAMESPACE":id}))
        }
        "ListNamespaces" => {
            let mut statement = db.prepare(
                "SELECT id FROM discovery_namespaces WHERE account=?1 AND region=?2 ORDER BY id",
            )?;
            let values = statement
                .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
                .map(|id| namespace(db, ctx, &id?))
                .collect::<Result<Vec<_>, Error>>()?;
            page(
                ctx,
                action,
                input,
                "Namespaces",
                filter(
                    values,
                    input,
                    &[
                        ("TYPE", "/Type"),
                        ("NAME", "/Name"),
                        ("HTTP_NAME", "/Properties/HttpProperties/HttpName"),
                        ("RESOURCE_OWNER", "/ResourceOwner"),
                    ],
                )?,
                100,
            )
        }
        _ => Err(Error::unsupported(action)),
    }
}

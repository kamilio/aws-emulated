use super::*;

/// Materialize the account's ambient network once, without recreating deleted defaults.
/// Saved scopes from before this marker existed keep their existing topology.
pub fn initialize(app: &App, ctx: &Context) -> Result<(), Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let initialized: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='region-state' AND id='default-network')",
        params![ctx.account,ctx.region], |row| row.get(0),
    )?;
    if !initialized {
        let existing: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2)",
            params![ctx.account, ctx.region],
            |row| row.get(0),
        )?;
        if !existing {
            control(&tx, ctx, "CreateDefaultVpc", &json!({}))?;
        }
        save(&tx, ctx, "region-state", "default-network", &json!({}))?;
    }
    super::dhcp::initialize(&tx, ctx)?;
    tx.commit()?;
    Ok(())
}

pub fn vpc(db: &Connection, ctx: &Context) -> Result<Value, Error> {
    list(db, ctx, "vpc")?
        .into_iter()
        .find(|vpc| vpc["isDefault"] == true)
        .ok_or_else(|| {
            Error::new(
                "DefaultVpcDoesNotExist",
                "No default VPC exists in this region",
            )
        })
}

pub fn group(db: &Connection, ctx: &Context, input: &Value) -> Result<String, Error> {
    match (input["GroupId"].as_str(), input["GroupName"].as_str()) {
        (Some(_), Some(_)) => Err(Error::new(
            "InvalidParameterCombination",
            "Specify GroupId or GroupName, not both",
        )),
        (Some(id), None) => Ok(id.to_owned()),
        (None, Some(name)) => {
            let vpc = vpc(db, ctx)?;
            list(db, ctx, "security-group")?
                .into_iter()
                .find(|group| group["vpcId"] == vpc["vpcId"] && group["groupName"] == name)
                .map(|group| text(&group, "groupId").to_owned())
                .ok_or_else(|| {
                    Error::new(
                        "InvalidGroup.NotFound",
                        format!("Security group {name} does not exist in the default VPC"),
                    )
                })
        }
        (None, None) => Err(Error::new(
            "MissingParameter",
            "GroupId or GroupName is required",
        )),
    }
}

pub fn subnet(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let vpc = vpc(db, ctx)?;
    let mut subnets = list(db, ctx, "subnet")?;
    subnets.retain(|subnet| {
        subnet["vpcId"] == vpc["vpcId"]
            && subnet["defaultForAz"] == true
            && input["Placement.AvailabilityZone"]
                .as_str()
                .is_none_or(|zone| zone.is_empty() || subnet["availabilityZone"] == zone)
            && input["Placement.AvailabilityZoneId"]
                .as_str()
                .is_none_or(|zone| zone.is_empty() || subnet["availabilityZoneId"] == zone)
    });
    subnets.sort_by(|a, b| text(a, "availabilityZone").cmp(text(b, "availabilityZone")));
    subnets.into_iter().next().ok_or_else(|| {
        Error::new(
            "DefaultSubnetNotFound",
            "No default subnet exists for this placement; specify a subnet",
        )
    })
}

fn create_subnet(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    if input["Ipv6Native"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false)
    {
        return Err(Error::unsupported("IPv6-only default subnets"));
    }
    let zones = (b'a'..=b'f')
        .map(|letter| format!("{}{}", ctx.region, letter as char))
        .collect::<Vec<_>>();
    let zone = match (
        input["AvailabilityZone"].as_str(),
        input["AvailabilityZoneId"].as_str(),
    ) {
        (None, None) => {
            return Err(Error::new(
                "MissingParameter",
                "Specify AvailabilityZone or AvailabilityZoneId",
            ));
        }
        (Some(_), Some(_)) => {
            return Err(Error::new(
                "InvalidParameterCombination",
                "Specify only one availability zone selector",
            ));
        }
        (Some(name), None) => zones.iter().find(|zone| zone.as_str() == name),
        (None, Some(id)) => zones.iter().find(|zone| zone_id(zone) == id),
    }
    .ok_or_else(|| invalid("Unknown availability zone"))?;
    let vpc = vpc(db, ctx)?;
    let existing = list(db, ctx, "subnet")?
        .into_iter()
        .filter(|subnet| subnet["vpcId"] == vpc["vpcId"])
        .collect::<Vec<_>>();
    if existing
        .iter()
        .any(|subnet| subnet["defaultForAz"] == true && subnet["availabilityZone"] == *zone)
    {
        return Err(Error::new(
            "DefaultSubnetAlreadyExistsInAvailabilityZone",
            "A default subnet already exists in this availability zone",
        ));
    }
    let ranges = existing
        .iter()
        .map(|subnet| cidr(text(subnet, "cidrBlock")))
        .collect::<Result<Vec<_>, _>>()?;
    let network = cidr(text(&vpc, "cidrBlock"))?;
    let base = u32::from(network.network());
    let range = (0..16)
        .map(|index| {
            Ipv4Net::new(std::net::Ipv4Addr::from(base + index * 4096), 20)
                .expect("default subnet range")
        })
        .find(|range| {
            network.contains(range)
                && !ranges.iter().any(|other| {
                    range.contains(&other.network()) || other.contains(&range.network())
                })
        })
        .ok_or_else(|| {
            Error::new(
                "InsufficientAddressCapacity",
                "The default VPC has no available /20 subnet range",
            )
        })?;
    super::create_subnet(
        db,
        ctx,
        &json!({"VpcId":vpc["vpcId"],"CidrBlock":range.to_string(),"AvailabilityZone":zone}),
        true,
    )
}

pub fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "CreateDefaultSubnet" {
        return Ok(json!({"subnet":create_subnet(db,ctx,input)?}));
    }
    if list(db, ctx, "vpc")?
        .iter()
        .any(|vpc| vpc["isDefault"] == true)
    {
        return Err(Error::new(
            "DefaultVpcAlreadyExists",
            "A default VPC already exists in this region",
        ));
    }
    let vpc = super::create_vpc(db, ctx, &json!({"CidrBlock":"172.31.0.0/16"}), true)?;
    let id = text(&vpc, "vpcId");
    let gateway = new_id("igw");
    save(
        db,
        ctx,
        "internet-gateway",
        &gateway,
        &json!({"internetGatewayId":gateway,"ownerId":ctx.account,"attachmentSet":[{"vpcId":id,"state":"available"}],"tagSet":[]}),
    )?;
    let mut table = list(db, ctx, "route-table")?
        .into_iter()
        .find(|table| table["vpcId"] == id)
        .ok_or_else(|| Error::internal("Default VPC has no route table"))?;
    table["routeSet"].as_array_mut().expect("route set").push(json!({"destinationCidrBlock":"0.0.0.0/0","gatewayId":gateway,"state":"active","origin":"CreateRoute"}));
    save(db, ctx, "route-table", text(&table, "routeTableId"), &table)?;
    for letter in b'a'..=b'f' {
        create_subnet(
            db,
            ctx,
            &json!({"AvailabilityZone":format!("{}{}",ctx.region,letter as char)}),
        )?;
    }
    Ok(json!({"vpc":vpc}))
}

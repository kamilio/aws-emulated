use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

const KIND: &str = "subnet-cidr-reservation";
const ID: &str = "subnetCidrReservationId";

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "DeleteSubnetCidrReservation" {
        let id = required(input, "SubnetCidrReservationId")?;
        let row = load(db, ctx, KIND, id)?;
        remove(db, ctx, KIND, id)?;
        update_subnet_capacity(db, ctx, required(&row, "subnetId")?)?;
        return Ok(json!({"deletedSubnetCidrReservation":row}));
    }
    let id = required(input, "SubnetId")?;
    let subnet = load(db, ctx, "subnet", id)?;
    if action == "CreateSubnetCidrReservation" {
        let block = required(input, "Cidr")?
            .parse::<IpNet>()
            .map_err(|_| invalid("Invalid CIDR"))?
            .trunc();
        let inside = match block {
            IpNet::V4(net) => cidr(required(&subnet, "cidrBlock")?)?.contains(&net),
            IpNet::V6(_) => subnet["ipv6CidrBlockAssociationSet"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|a| {
                    a["ipv6CidrBlockState"]["state"] == "associated"
                        && text(a, "ipv6CidrBlock")
                            .parse::<IpNet>()
                            .is_ok_and(|net| net.contains(&block))
                }),
        };
        if !inside {
            return Err(invalid("CIDR must be inside the subnet"));
        }
        let kind = required(input, "ReservationType")?;
        if !matches!(kind, "explicit" | "prefix") {
            return Err(invalid("Invalid reservation type"));
        }
        if aws_mock::ec2_catalog::subnet_reservations(db, ctx, id)?
            .iter()
            .any(|(net, _)| net.contains(&block) || block.contains(net))
        {
            return Err(invalid("Subnet CIDR reservations cannot overlap"));
        }
        let reservation = new_id("scr");
        let mut row = json!({ID:reservation,"subnetId":id,"ownerId":ctx.account,"cidr":block.to_string(),"reservationType":kind,"tagSet":tags(input,KIND)?});
        if let Some(description) = input.get("Description") {
            row["description"] = description.clone();
        }
        save(db, ctx, KIND, &reservation, &row)?;
        update_subnet_capacity(db, ctx, id)?;
        return Ok(json!({"subnetCidrReservation":row}));
    }
    let limit = text(input, "MaxResults");
    let limit = if limit.is_empty() {
        1000
    } else {
        limit
            .parse::<usize>()
            .ok()
            .filter(|v| (5..=1000).contains(v))
            .ok_or_else(|| invalid("MaxResults must be between 5 and 1000"))?
    };
    let scope = json!([ctx.account, ctx.region, id, indexed(input, "Filter")]);
    let mut rows = selected(db, ctx, KIND, "SubnetCidrReservationId", input)?;
    rows.retain(|r| r["subnetId"] == id);
    rows.sort_by(|a, b| text(a, ID).cmp(text(b, ID)));
    if let Some(token) = input["NextToken"].as_str() {
        let bad = || Error::new("InvalidNextToken", "Invalid reservation cursor");
        let cursor: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?)
                .map_err(|_| bad())?;
        if cursor["scope"] != scope {
            return Err(bad());
        }
        let last = cursor["last"].as_str().ok_or_else(bad)?;
        rows.retain(|row| text(row, ID) > last);
    }
    let mut response = json!({});
    if rows.len() > limit {
        rows.truncate(limit);
        response["nextToken"] = json!(
            URL_SAFE_NO_PAD.encode(json!({"scope":scope,"last":rows[limit-1][ID]}).to_string())
        );
    }
    let (v6, v4): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|row| text(row, "cidr").contains(':'));
    response["subnetIpv4CidrReservationSet"] = Value::Array(v4);
    response["subnetIpv6CidrReservationSet"] = Value::Array(v6);
    Ok(response)
}

//! Catalog-backed VPC attachments and route-table membership; no packet forwarding.
use super::*;
const ATTACHMENT: &str = "transit-gateway-attachment";
const ASSOCIATION: &str = "transit-gateway-association";
const PROPAGATION: &str = "transit-gateway-propagation";

fn options(input: &Value, options: &mut Value) -> Result<(), Error> {
    for (key, value) in input
        .as_object()
        .ok_or_else(|| invalid("Expected Query fields"))?
    {
        let Some(field) = key.strip_prefix("Options.") else {
            continue;
        };
        let target = match field {
            "DnsSupport" => "dnsSupport",
            "Ipv6Support" => "ipv6Support",
            "ApplianceModeSupport" => "applianceModeSupport",
            _ => {
                return Err(Error::unsupported(&format!(
                    "VPC attachment option {field}"
                )));
            }
        };
        if !matches!(value.as_str(), Some("enable" | "disable")) {
            return Err(invalid("Expected enable or disable"));
        }
        options[target] = value.clone();
    }
    Ok(())
}
fn subnets(db: &Connection, ctx: &Context, vpc: &str, ids: &[String]) -> Result<(), Error> {
    if ids.is_empty() {
        return Err(invalid("At least one subnet is required"));
    }
    let mut zones = std::collections::BTreeSet::new();
    let mut unique = std::collections::BTreeSet::new();
    for id in ids {
        let subnet = load(db, ctx, "subnet", id)?;
        if subnet["vpcId"] != vpc {
            return Err(invalid("Subnet does not belong to the attachment VPC"));
        }
        if !unique.insert(id) || !zones.insert(required(&subnet, "availabilityZone")?.to_owned()) {
            return Err(invalid("Specify only one subnet in each Availability Zone"));
        }
        if subnet["state"] != "available" {
            return Err(Error::new("IncorrectState", "Subnet must be available"));
        }
    }
    Ok(())
}
fn membership(attachment: &Value, table: &str, state: &str) -> Value {
    json!({"transitGatewayRouteTableId":table,"transitGatewayAttachmentId":attachment["transitGatewayAttachmentId"],"resourceId":attachment["vpcId"],"resourceType":"vpc","state":state})
}
fn filtered(mut rows: Vec<Value>, input: &Value) -> Result<Vec<Value>, Error> {
    for filter in indexed(input, "Filter") {
        let name = required(&filter, "Name")?;
        let patterns = values(&filter, "Value")
            .iter()
            .map(|v| glob::Pattern::new(v).map_err(|_| invalid("Invalid filter pattern")))
            .collect::<Result<Vec<_>, _>>()?;
        if patterns.is_empty() {
            return Err(invalid("Filter requires values"));
        }
        let field = match name {
            "transit-gateway-id" => "transitGatewayId",
            "transit-gateway-route-table-id" => "transitGatewayRouteTableId",
            "transit-gateway-attachment-id" => "transitGatewayAttachmentId",
            "vpc-id" => "vpcId",
            "vpc-owner-id" => "vpcOwnerId",
            "state" => "state",
            "resource-id" => "resourceId",
            "resource-type" => "resourceType",
            "resource-owner-id" => "resourceOwnerId",
            "transit-gateway-owner-id" => "transitGatewayOwnerId",
            "association.transit-gateway-route-table-id" => "transitGatewayRouteTableId",
            "association.state" => "state",
            "tag-key" => name,
            _ if name.starts_with("tag:") => name,
            _ => return Err(invalid("Unsupported transit gateway attachment filter")),
        };
        rows.retain(|row| {
            let candidates = if let Some(key) = name.strip_prefix("tag:") {
                row["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|tag| tag["key"] == key)
                    .filter_map(|tag| tag["value"].as_str())
                    .collect::<Vec<_>>()
            } else if name == "tag-key" {
                row["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|tag| tag["key"].as_str())
                    .collect()
            } else if name.starts_with("association.") {
                row["association"][field].as_str().into_iter().collect()
            } else {
                row[field].as_str().into_iter().collect()
            };
            candidates
                .iter()
                .any(|v| patterns.iter().any(|p| p.matches(v)))
        });
    }
    Ok(rows)
}

pub(super) fn control(
    db: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if action == "GetTransitGatewayAttachmentPropagations" {
        let id = required(input, "TransitGatewayAttachmentId")?;
        load(db, ctx, ATTACHMENT, id)?;
        let rows = list(db, ctx, PROPAGATION)?
            .into_iter()
            .filter(|row| row["transitGatewayAttachmentId"] == id)
            .collect();
        return endpoints::page(
            filtered(rows, input)?,
            input,
            "transitGatewayAttachmentPropagations",
        );
    }
    if matches!(
        action,
        "DescribeTransitGatewayAttachments" | "DescribeTransitGatewayVpcAttachments"
    ) {
        let ids = values(input, "TransitGatewayAttachmentIds");
        let mut rows = if ids.is_empty() {
            list(db, ctx, ATTACHMENT)?
        } else {
            ids.iter()
                .map(|id| load(db, ctx, ATTACHMENT, id))
                .collect::<Result<Vec<_>, _>>()?
        };
        let associations = list(db, ctx, ASSOCIATION)?;
        for row in &mut rows {
            if let Some(assoc) = associations
                .iter()
                .find(|a| a["transitGatewayAttachmentId"] == row["transitGatewayAttachmentId"])
            {
                row["association"] = json!({"transitGatewayRouteTableId":assoc["transitGatewayRouteTableId"],"state":assoc["state"]});
            }
        }
        return endpoints::page(
            filtered(rows, input)?,
            input,
            if action == "DescribeTransitGatewayAttachments" {
                "transitGatewayAttachments"
            } else {
                "transitGatewayVpcAttachments"
            },
        );
    }
    if action == "CreateTransitGatewayVpcAttachment" {
        let gateway_id = required(input, "TransitGatewayId")?;
        let gateway = load(db, ctx, "transit-gateway", gateway_id)?;
        if gateway["state"] != "available" {
            return Err(Error::new(
                "IncorrectState",
                "Transit gateway must be available",
            ));
        }
        let vpc_id = required(input, "VpcId")?;
        let vpc = load(db, ctx, "vpc", vpc_id)?;
        if vpc["state"] != "available" {
            return Err(Error::new("IncorrectState", "VPC must be available"));
        }
        if list(db, ctx, ATTACHMENT)?
            .iter()
            .any(|a| a["transitGatewayId"] == gateway_id && a["vpcId"] == vpc_id)
        {
            return Err(Error::new(
                "DuplicateTransitGatewayAttachment",
                "VPC is already attached to this transit gateway",
            ));
        }
        let ids = values(input, "SubnetIds");
        subnets(db, ctx, vpc_id, &ids)?;
        let mut opts =
            json!({"dnsSupport":"enable","ipv6Support":"disable","applianceModeSupport":"disable"});
        options(input, &mut opts)?;
        let id = new_id("tgw-attach");
        let doc = json!({"transitGatewayAttachmentId":id,"transitGatewayId":gateway_id,"vpcId":vpc_id,"vpcOwnerId":ctx.account,"resourceId":vpc_id,"resourceOwnerId":ctx.account,"resourceType":"vpc","transitGatewayOwnerId":gateway["ownerId"],"state":"available","subnetIds":ids,"creationTime":chrono::Utc::now().to_rfc3339(),"options":opts,"tagSet":tags(input,ATTACHMENT)?});
        save(db, ctx, ATTACHMENT, &id, &doc)?;
        for (flag, key, kind, state) in [
            (
                "defaultRouteTableAssociation",
                "associationDefaultRouteTableId",
                ASSOCIATION,
                "associated",
            ),
            (
                "defaultRouteTablePropagation",
                "propagationDefaultRouteTableId",
                PROPAGATION,
                "enabled",
            ),
        ] {
            if gateway["options"][flag] == "enable" {
                let table = required(&gateway["options"], key)?;
                load(db, ctx, "transit-gateway-route-table", table)?;
                save(
                    db,
                    ctx,
                    kind,
                    &if kind == ASSOCIATION {
                        id.clone()
                    } else {
                        format!("{table}/{id}")
                    },
                    &membership(&doc, table, state),
                )?;
            }
        }
        return Ok(json!({"transitGatewayVpcAttachment":doc}));
    }
    if matches!(
        action,
        "ModifyTransitGatewayVpcAttachment" | "DeleteTransitGatewayVpcAttachment"
    ) {
        let id = required(input, "TransitGatewayAttachmentId")?;
        let mut doc = load(db, ctx, ATTACHMENT, id)?;
        if action == "DeleteTransitGatewayVpcAttachment" {
            for kind in [ASSOCIATION, PROPAGATION] {
                for row in list(db, ctx, kind)?
                    .iter()
                    .filter(|a| a["transitGatewayAttachmentId"] == id)
                {
                    let key = if kind == ASSOCIATION {
                        id.to_owned()
                    } else {
                        format!("{}/{}", required(row, "transitGatewayRouteTableId")?, id)
                    };
                    remove(db, ctx, kind, &key)?;
                }
            }
            transit_routes::detach(db, ctx, id)?;
            remove(db, ctx, ATTACHMENT, id)?;
            doc["state"] = json!("deleted");
        } else {
            let mut ids = doc["subnetIds"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id.as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            let remove_ids = values(input, "RemoveSubnetIds");
            let add_ids = values(input, "AddSubnetIds");
            if remove_ids.iter().any(|id| add_ids.contains(id)) {
                return Err(invalid("A subnet cannot be added and removed together"));
            }
            for id in remove_ids {
                let index = ids
                    .iter()
                    .position(|v| *v == id)
                    .ok_or_else(|| invalid("Subnet is not attached"))?;
                ids.remove(index);
            }
            ids.extend(add_ids);
            subnets(db, ctx, required(&doc, "vpcId")?, &ids)?;
            options(input, &mut doc["options"])?;
            doc["subnetIds"] = json!(ids);
            save(db, ctx, ATTACHMENT, id, &doc)?;
        }
        return Ok(json!({"transitGatewayVpcAttachment":doc}));
    }
    let table_id = required(input, "TransitGatewayRouteTableId")?;
    let table = load(db, ctx, "transit-gateway-route-table", table_id)?;
    let association = action.contains("Association")
        || matches!(
            action,
            "AssociateTransitGatewayRouteTable" | "DisassociateTransitGatewayRouteTable"
        );
    let kind = if association {
        ASSOCIATION
    } else {
        PROPAGATION
    };
    if action.starts_with("Get") {
        let rows = list(db, ctx, kind)?
            .into_iter()
            .filter(|a| a["transitGatewayRouteTableId"] == table_id)
            .collect();
        return endpoints::page(
            filtered(rows, input)?,
            input,
            if association {
                "associations"
            } else {
                "transitGatewayRouteTablePropagations"
            },
        );
    }
    if input
        .get("TransitGatewayRouteTableAnnouncementId")
        .is_some()
    {
        return Err(Error::unsupported(
            "Transit gateway route table announcements",
        ));
    }
    let id = required(input, "TransitGatewayAttachmentId")?;
    let attachment = load(db, ctx, ATTACHMENT, id)?;
    if attachment["transitGatewayId"] != table["transitGatewayId"] {
        return Err(invalid(
            "Attachment and route table belong to different gateways",
        ));
    }
    let key = if association {
        id.to_owned()
    } else {
        format!("{table_id}/{id}")
    };
    let existing = list(db, ctx, kind)?.into_iter().find(|row| {
        row["transitGatewayAttachmentId"] == id
            && (association || row["transitGatewayRouteTableId"] == table_id)
    });
    let creating = matches!(
        action,
        "AssociateTransitGatewayRouteTable" | "EnableTransitGatewayRouteTablePropagation"
    );
    if creating && existing.is_some() {
        return Err(Error::new(
            if association {
                "Resource.AlreadyAssociated"
            } else {
                "TransitGatewayRouteTablePropagation.Duplicate"
            },
            "Attachment already has this route-table membership",
        ));
    }
    if !creating
        && existing
            .as_ref()
            .is_none_or(|row| row["transitGatewayRouteTableId"] != table_id)
    {
        return Err(Error::new(
            "InvalidAssociationID.NotFound",
            "Attachment has no matching route-table membership",
        ));
    }
    let state = match (association, creating) {
        (true, true) => "associated",
        (true, false) => "disassociated",
        (false, true) => "enabled",
        (false, false) => "disabled",
    };
    let row = membership(&attachment, table_id, state);
    if creating {
        save(db, ctx, kind, &key, &row)?;
    } else {
        remove(db, ctx, kind, &key)?;
    }
    Ok(json!({(if association {"association"} else {"propagation"}):row}))
}

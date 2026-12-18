use aws_mock::ec2_catalog::{
    allocate_ips_excluding_prefixes, boolean, check_eks_dependency, check_elasticache_dependency,
    check_elbv2_dependency, check_msk_dependency, check_rds_dependency, check_vpc_link_dependency,
    cidr, connection_tracking, create_group, create_interface, delete_group, indexed,
    interface_groups, invalid, kind_for_id, missing, new_id, normalize_security_group_rule, private_dns,
    reject_unsupported_interface_fields, remove, required, security_group_protocol, tags, text,
    update_subnet_capacity, values,
};
pub(crate) use aws_mock::ec2_catalog::{list, load, save};
mod acls;
mod addresses;
pub(crate) mod defaults;
mod dhcp;
mod egress;
mod transit;
mod transit_attachments;
mod transit_routes;
mod endpoints;
pub(crate) mod privatelink;
pub(crate) mod flow_logs;
pub(crate) mod instances;
mod ipv6;
mod ipam;
mod keypairs;
pub(crate) mod rds_network;
pub(crate) mod cache_network;
mod metadata;
pub(crate) mod msk_network;
pub(crate) mod ecs_network;
pub(crate) mod gateway_network;
pub(crate) mod elbv2_network;
pub(crate) mod autoscaling;
mod nat;
mod network;
mod peering;
mod prefix_lists;
mod reservations;
mod placement;
mod event_windows;
mod hosts;
mod subnet_reservations;
mod fleets;
pub(crate) mod templates;
pub(crate) use metadata::request as metadata_request;

use crate::{
    App,
    protocol::{Context, Error},
};
use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};
use ipnet::{IpNet, Ipv4Net};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub async fn handle(
    app: &std::sync::Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    defaults::initialize(app, ctx)?;
    protect_managed(app, ctx, action, input)?;
    if action == "GetGroupsForCapacityReservation" {
        return reservations::groups(app, ctx, input).await;
    }
    if reservations::handles(action) || matches!(action, "RunInstances" | "CreateFleet" | "StartInstances" | "DescribeInstances") {
        reservations::reconcile_groups(app, ctx).await?;
    }
    if keypairs::handles(action) {
        return keypairs::handle(app, ctx, action, input).await;
    }
    if matches!(
        action,
        "AssociateAddress"
            | "DisassociateAddress"
            | "AssignPrivateIpAddresses"
            | "UnassignPrivateIpAddresses"
    ) {
        return addresses::handle(app, ctx, action, input).await;
    }
    if instances::handles(action) {
        return instances::handle(app, ctx, action, input).await;
    }
    let _operation = if action.starts_with("Describe") || action.starts_with("Get") {
        None
    } else {
        Some(app.store.ec2_operations.lock().await)
    };
    if fleets::handles(action) {
        return fleets::handle(app, ctx, action, input).await;
    }
    if templates::handles(action) {
        return templates::handle(app, ctx, action, input).await;
    }
    let result = control(app, ctx, action, input)?;
    if flow_logs::handles(action) { app.instances.network.flow_logs().refresh(app)?; }
    Ok(result)
}

// The Docker worker backend owns these resources even in builds without EKS.
// Reject mutations before dispatching to QEMU, EBS, or VPC handlers.
fn protect_managed(app: &App, ctx: &Context, action: &str, input: &Value) -> Result<(), Error> {
    if action.starts_with("Describe")
        || action.starts_with("Get")
        || matches!(action, "CreateTags" | "DeleteTags")
    {
        return Ok(());
    }
    let db = app.store.lock()?;
    for (key, value) in input.as_object().into_iter().flatten() {
        if !key.split('.').any(|part| {
            matches!(
                part,
                "InstanceId"
                    | "VolumeId"
                    | "ImageId"
                    | "SourceImageId"
                    | "NetworkInterfaceId"
                    | "AttachmentId"
                    | "LaunchTemplateId"
                    | "LaunchTemplateName"
            )
        }) {
            continue;
        }
        let Some(value) = value.as_str() else {
            continue;
        };
        let service_owned: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND id=?3 AND json_extract(attributes,'$.runtime') IN ('msk','resolver','privatelink'))",
            params![ctx.account,ctx.region,value], |row|row.get(0))?;
        if service_owned {
            return Err(Error::new("OperationNotPermitted", "The network interface is managed by its requesting service"));
        }
        let owned: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND json_extract(attributes,'$.runtime')='eks' AND (id=?3 OR json_extract(document,'$.launchTemplateName')=?3 OR json_extract(document,'$.attachment.attachmentId')=?3))",
            params![ctx.account,input["SourceRegion"].as_str().unwrap_or(&ctx.region),value],|r|r.get(0))?;
        if owned {
            if (cfg!(feature = "eks") || aws_mock::ec2_catalog::eks_compute::owns(&db,ctx,value)?)
                && matches!(
                    action,
                    "StartInstances" | "StopInstances" | "RebootInstances" | "TerminateInstances"
                )
            {
                continue;
            }
            return Err(Error::unsupported(
                "This operation is unavailable for managed EKS compute resources",
            ));
        }
    }
    Ok(())
}

fn validate_route_network(
    db: &Connection,
    ctx: &Context,
    table: &Value,
    network: IpNet,
    field: &str,
    local: bool,
) -> Result<(), Error> {
    let vpc = load(db, ctx, "vpc", text(table, "vpcId"))?;
    let vpc_networks = std::iter::once(required(&vpc, "cidrBlock")?)
        .chain(
            vpc["ipv6CidrBlockAssociationSet"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|a| a["ipv6CidrBlock"].as_str()),
        )
        .map(|cidr| {
            cidr.parse::<IpNet>()
                .map_err(|_| Error::internal("Invalid stored VPC CIDR"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let reserved: IpNet = match network {
        IpNet::V4(_) => "169.254.168.0/22",
        IpNet::V6(_) => "fd00:ec2::/32",
    }
    .parse()
    .expect("reserved CIDR");
    if network.prefix_len() >= reserved.prefix_len() && reserved.contains(&network.network()) {
        return Err(invalid("Route destination is reserved for AWS services"));
    }
    let more_specific = vpc_networks
        .iter()
        .any(|vpc| network.prefix_len() > vpc.prefix_len() && vpc.contains(&network.network()));
    if more_specific
        && !list(db, ctx, "subnet")?.iter().any(|subnet| {
            subnet["vpcId"] == table["vpcId"]
                && (subnet["cidrBlock"] == network.to_string()
                    || subnet["ipv6CidrBlockAssociationSet"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|a| a["ipv6CidrBlock"] == network.to_string()))
        })
    {
        return Err(invalid(
            "A route more specific than the VPC local route must match an entire subnet",
        ));
    }
    if (local || more_specific)
        && !matches!(
            field,
            "LocalTarget" | "NetworkInterfaceId" | "InstanceId" | "NatGatewayId" | "VpcEndpointId"
        )
    {
        return Err(invalid(
            "VPC appliance routes require a network interface, instance, NAT gateway or Gateway Load Balancer endpoint",
        ));
    }
    Ok(())
}

fn instance_route_active(db: &Connection, ctx: &Context, route: &Value) -> Result<bool, Error> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM ec2_resources i JOIN ec2_resources n ON n.account=i.account AND n.region=i.region
         WHERE i.account=?1 AND i.region=?2 AND i.kind='instance' AND i.id=?3 AND n.kind='network-interface' AND n.id=?4
         AND json_extract(i.document,'$.instanceState.name')='running'
         AND json_extract(n.document,'$.attachment.instanceId')=i.id
         AND json_extract(n.document,'$.attachment.status')='attached'
         AND json_extract(n.document,'$.vpcId')=json_extract(i.document,'$.vpcId'))",
        params![
            ctx.account,
            ctx.region,
            text(route, "instanceId"),
            text(route, "networkInterfaceId")
        ],
        |row| row.get(0),
    )?)
}

fn create_network_interface(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    let Some(token) = input.get("ClientToken") else {
        return Ok(json!({"networkInterface":create_interface(db, ctx, input)?}));
    };
    let token = token
        .as_str()
        .filter(|token| !token.is_empty() && token.len() <= 64 && token.is_ascii())
        .ok_or_else(|| invalid("ClientToken must contain 1 to 64 ASCII characters"))?;
    // Compare the caller's request, not addresses/defaults chosen by EC2 or
    // mutable interface attributes. Set order and signing fields are irrelevant.
    let mut request = input.clone();
    request
        .as_object_mut()
        .expect("Query input")
        .retain(|key, _| {
            !matches!(
                key.as_str(),
                "Action"
                    | "Version"
                    | "ClientToken"
                    | "Signature"
                    | "SignatureMethod"
                    | "SignatureVersion"
                    | "AWSAccessKeyId"
                    | "SecurityToken"
                    | "Timestamp"
                    | "Expires"
            ) && !key.starts_with("X-Amz-")
        });
    for prefix in [
        "SecurityGroupId",
        "PrivateIpAddresses",
        "Ipv6Addresses",
        "Ipv6Address",
        "Ipv6Prefix",
        "Ipv4Prefix",
        "TagSpecification",
    ] {
        let mut entries = if prefix == "SecurityGroupId" {
            values(input, prefix)
                .into_iter()
                .map(Value::String)
                .collect::<Vec<_>>()
        } else if prefix == "TagSpecification" {
            let mut specifications = indexed(input, prefix);
            for specification in &mut specifications {
                let mut tags = indexed(specification, "Tag");
                tags.sort_by_cached_key(Value::to_string);
                specification
                    .as_object_mut()
                    .expect("Query tag specification")
                    .retain(|key, _| !key.starts_with("Tag."));
                specification["Tags"] = json!(tags);
            }
            specifications
        } else {
            indexed(input, prefix)
        };
        entries.sort_by_cached_key(Value::to_string);
        request
            .as_object_mut()
            .expect("Query input")
            .retain(|key, _| !key.starts_with(&format!("{prefix}.")));
        if !matches!(prefix, "Ipv6Prefix" | "Ipv4Prefix") || !entries.is_empty() {
            request[prefix] = json!(entries);
        }
    }
    let prior: Option<(String, String)> = db.query_row(
        "SELECT request,response FROM ec2_interface_requests WHERE account=?1 AND region=?2 AND token=?3",
        params![ctx.account, ctx.region, token], |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    if let Some((previous, response)) = prior {
        if serde_json::from_str::<Value>(&previous)? != request {
            return Err(Error::new(
                "IdempotentParameterMismatch",
                "ClientToken was used with different network interface parameters",
            ));
        }
        let mut response: Value = serde_json::from_str(&response)?;
        let id = required(&response["networkInterface"], "networkInterfaceId")?;
        match load(db, ctx, "network-interface", id) {
            Ok(interface) => response["networkInterface"] = interface,
            // Retain the original receipt after deletion; a delayed retry must
            // never recreate the interface or consume another subnet address.
            Err(error) if error.code == "InvalidNetworkInterfaceID.NotFound" => {}
            Err(error) => return Err(error),
        }
        return Ok(response);
    }
    let response =
        json!({"clientToken":token,"networkInterface":create_interface(db, ctx, input)?});
    db.execute("INSERT INTO ec2_interface_requests(account,region,token,request,response) VALUES(?1,?2,?3,?4,?5)",
        params![ctx.account, ctx.region, token, request.to_string(), response.to_string()])?;
    Ok(response)
}

fn control(app: &App, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        action if placement::handles(action) => placement::control(&tx, ctx, action, input),
        action if hosts::handles(action) => hosts::control(&tx, ctx, action, input),
        action if event_windows::handles(action) => event_windows::control(&tx, ctx, action, input),
        "CreateSubnetCidrReservation" | "DeleteSubnetCidrReservation" | "GetSubnetCidrReservations" =>
            subnet_reservations::control(&tx, ctx, action, input),
        action if reservations::handles(action) => reservations::control(&tx, ctx, action, input),
        action if privatelink::handles(action) => privatelink::control(&tx, ctx, action, input),
        action if flow_logs::handles(action) => flow_logs::control(&tx, ctx, action, input),
        action if ipam::handles(action) => ipam::control(&tx, ctx, action, input),
        action if ipv6::handles(action) => ipv6::control(&tx, ctx, action, input),
        action if prefix_lists::handles(action) => prefix_lists::control(&tx, ctx, action, input),
        action if dhcp::handles(action) => dhcp::control(&tx, ctx, action, input),
        action if endpoints::handles(action) => endpoints::control(&tx, ctx, action, input),
        "CreateTransitGatewayVpcAttachment" | "DescribeTransitGatewayVpcAttachments" | "ModifyTransitGatewayVpcAttachment" | "DeleteTransitGatewayVpcAttachment" | "DescribeTransitGatewayAttachments"
        | "AssociateTransitGatewayRouteTable" | "DisassociateTransitGatewayRouteTable" | "GetTransitGatewayRouteTableAssociations"
        | "EnableTransitGatewayRouteTablePropagation" | "DisableTransitGatewayRouteTablePropagation" | "GetTransitGatewayRouteTablePropagations" | "GetTransitGatewayAttachmentPropagations" => transit_attachments::control(&tx,ctx,action,input),
        "CreateTransitGatewayRoute" | "ReplaceTransitGatewayRoute" | "DeleteTransitGatewayRoute" | "SearchTransitGatewayRoutes" => transit_routes::control(&tx,ctx,action,input),
        "CreateTransitGateway" | "ModifyTransitGateway" | "DeleteTransitGateway"
        | "DescribeTransitGateways" | "CreateTransitGatewayRouteTable"
        | "DeleteTransitGatewayRouteTable" | "DescribeTransitGatewayRouteTables" =>
            transit::control(&tx, ctx, action, input),
        action if egress::handles(action) => egress::control(&tx, ctx, action, input),
        action if peering::handles(action) => peering::control(&tx, ctx, action, input),
        action if nat::handles(action) => nat::control(&tx, ctx, action, input),
        action if addresses::handles(action) => addresses::control(&tx, ctx, action, input),
        action if acls::handles(action) => acls::control(&tx, ctx, action, input),
        "DescribeAccountAttributes" => {
            let names = values(input, "AttributeName");
            if names
                .iter()
                .any(|name| !matches!(name.as_str(), "supported-platforms" | "default-vpc"))
            {
                return Err(invalid("Unknown account attribute"));
            }
            let default = list(&tx, ctx, "vpc")?
                .into_iter()
                .find(|vpc| vpc["isDefault"] == true);
            let vpc_id = default
                .as_ref()
                .map(|vpc| text(vpc, "vpcId"))
                .unwrap_or("none");
            let attributes: Vec<Value> = [("supported-platforms", "VPC"), ("default-vpc", vpc_id)]
                .into_iter()
                .filter(|(name, _)| names.is_empty() || names.iter().any(|requested| requested == name))
                .map(|(name, value)| json!({"attributeName":name,"attributeValueSet":[{"attributeValue":value}]}))
                .collect();
            Ok(json!({"accountAttributeSet":attributes}))
        }
        "CreateDefaultVpc" | "CreateDefaultSubnet" => defaults::control(&tx, ctx, action, input),
        "CreateVpc" => Ok(json!({"vpc":create_vpc(&tx, ctx, input, false)?})),

        "DescribeVpcs" => Ok(json!({"vpcSet":selected(&tx,ctx,"vpc","VpcId",input)?})),
        "DescribeVpcAttribute" => {
            let id = required(input, "VpcId")?;
            load(&tx, ctx, "vpc", id)?;
            let name = required(input, "Attribute")?;
            let attrs: String=tx.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc' AND id=?3",params![ctx.account,ctx.region,id],|r| r.get(0))?;
            let attrs: Value = serde_json::from_str(&attrs)?;
            let value = attrs
                .get(name)
                .ok_or_else(|| invalid("Unknown VPC attribute"))?;
            Ok(json!({"vpcId":id,name:{"value":value}}))
        }
        "ModifyVpcAttribute" => {
            let id = required(input, "VpcId")?;
            load(&tx, ctx, "vpc", id)?;
            let attrs: String=tx.query_row("SELECT attributes FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='vpc' AND id=?3",params![ctx.account,ctx.region,id],|r| r.get(0))?;
            let mut attrs: Value = serde_json::from_str(&attrs)?;
            let mut changed = false;
            for name in [
                "EnableDnsSupport",
                "EnableDnsHostnames",
                "EnableNetworkAddressUsageMetrics",
            ] {
                if let Some(value) = input.get(format!("{name}.Value")) {
                    let key = format!("{}{}", name[..1].to_lowercase(), &name[1..]);
                    attrs[&key] = json!(boolean(value.as_str().unwrap_or_default())?);
                    changed = true;
                }
            }
            if !changed {
                return Err(invalid("A VPC attribute must be specified"));
            }
            tx.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND kind='vpc' AND id=?4",params![attrs.to_string(),ctx.account,ctx.region,id])?;
            Ok(json!({"return":true}))
        }
        "DeleteVpc" => {
            let vpc = required(input, "VpcId")?;
            load(&tx, ctx, "vpc", vpc)?;
            if list(&tx,ctx,"transit-gateway-attachment")?.iter().any(|a|a["vpcId"]==vpc) {
                return Err(Error::new("DependencyViolation","VPC has a transit gateway attachment"));
            }
            check_elbv2_dependency(&tx, ctx, "$.VpcId", "$", vpc)?;
            if list(&tx, ctx, "subnet")?
                .iter()
                .any(|s| text(s, "vpcId") == vpc)
                || list(&tx, ctx, "security-group")?
                    .iter()
                    .any(|s| text(s, "vpcId") == vpc && text(s, "groupName") != "default")
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "The VPC has dependent resources",
                ));
            }
            if list(&tx, ctx, "internet-gateway")?
                .into_iter()
                .chain(list(&tx, ctx, "egress-only-internet-gateway")?)
                .any(|gateway| {
                    gateway["attachmentSet"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|a| a["vpcId"] == vpc)
                }) || list(&tx, ctx, "route-table")?.iter().any(|table| {
                table["vpcId"] == vpc
                    && !table["associationSet"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|a| a["main"] == true)
            }) {
                return Err(Error::new(
                    "DependencyViolation",
                    "VPC has an internet gateway or a custom route table",
                ));
            }
            if list(&tx, ctx, "network-acl")?
                .iter()
                .any(|acl| acl["vpcId"] == vpc && acl["isDefault"] != true)
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "VPC has a custom network ACL",
                ));
            }
            if list(&tx, ctx, "vpc-endpoint")?
                .iter()
                .any(|endpoint| endpoint["vpcId"] == vpc)
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "VPC has a gateway endpoint",
                ));
            }
            for kind in ["security-group", "route-table", "network-acl"] {
                for resource in list(&tx, ctx, kind)? {
                    if text(&resource, "vpcId") == vpc {
                        let key = match kind {
                            "security-group" => "groupId",
                            "route-table" => "routeTableId",
                            _ => "networkAclId",
                        };
                        if kind == "security-group" {
                            delete_group(&tx, ctx, text(&resource, key))?;
                        } else {
                            remove(&tx, ctx, kind, text(&resource, key))?;
                        }
                    }
                }
            }
            peering::delete_vpc(&tx, ctx, vpc)?;
            ipam::release_resource(&tx,ctx,vpc,None)?;
            remove(&tx, ctx, "vpc", vpc)?;
            Ok(json!({"return":true}))
        }
        "CreateSubnet" => Ok(json!({"subnet":create_subnet(&tx, ctx, input, false)?})),

        "DescribeSubnets" => Ok(json!({"subnetSet":selected(&tx,ctx,"subnet","SubnetId",input)?})),
        "ModifySubnetAttribute" => {
            let id = required(input, "SubnetId")?;
            let mut subnet = load(&tx, ctx, "subnet", id)?;
            for (field, key) in [
                ("MapPublicIpOnLaunch", "mapPublicIpOnLaunch"),
                ("AssignIpv6AddressOnCreation", "assignIpv6AddressOnCreation"),
                ("EnableDns64", "enableDns64"),
            ] {
                if let Some(value) = input.get(format!("{field}.Value")) {
                    let value = boolean(value.as_str().unwrap_or_default())?;
                    if key == "assignIpv6AddressOnCreation"
                        && value
                        && subnet["ipv6CidrBlockAssociationSet"]
                            .as_array()
                            .is_none_or(Vec::is_empty)
                    {
                        return Err(invalid(
                            "IPv6 address assignment requires an associated subnet IPv6 CIDR",
                        ));
                    }
                    subnet[key] = json!(value);
                }
            }
            subnet["privateDnsNameOptionsOnLaunch"] = instances::hostnames::options(
                &subnet["privateDnsNameOptionsOnLaunch"],
                input["PrivateDnsHostnameTypeOnLaunch"].as_str(),
                input["EnableResourceNameDnsARecordOnLaunch.Value"].as_str(),
                input["EnableResourceNameDnsAAAARecordOnLaunch.Value"].as_str(),
            )?;
            save(&tx, ctx, "subnet", id, &subnet)?;
            Ok(json!({"return":true}))
        }
        "DeleteSubnet" => {
            let id = required(input, "SubnetId")?;
            load(&tx, ctx, "subnet", id)?;
            if list(&tx,ctx,"transit-gateway-attachment")?.iter().any(|a|a["subnetIds"].as_array().is_some_and(|ids|ids.iter().any(|v|v==id))) {
                return Err(Error::new("DependencyViolation","Subnet is used by a transit gateway attachment"));
            }
            check_eks_dependency(&tx, ctx, "subnetIds", id)?;
            check_msk_dependency(&tx, ctx, "clientSubnets", id)?;
            check_vpc_link_dependency(&tx, ctx, "$.subnetIds", id)?;
            check_elbv2_dependency(&tx, ctx, "$.AvailabilityZones", "$.SubnetId", id)?;
            check_rds_dependency(&tx, ctx, "$.DBSubnetGroup.Subnets", "SubnetIdentifier", id)?;
            check_elasticache_dependency(&tx, ctx, "$.Local.SubnetIds", "$", id)?;
            if list(&tx, ctx, "network-interface")?
                .iter()
                .any(|eni| eni["subnetId"] == id)
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "Subnet contains network interfaces",
                ));
            }
            for mut acl in list(&tx, ctx, "network-acl")? {
                acl["associationSet"]
                    .as_array_mut()
                    .ok_or_else(|| Error::internal("Invalid network ACL state"))?
                    .retain(|a| text(a, "subnetId") != id);
                save(&tx, ctx, "network-acl", text(&acl, "networkAclId"), &acl)?;
            }
            for mut table in list(&tx, ctx, "route-table")? {
                table["associationSet"]
                    .as_array_mut()
                    .expect("route associations")
                    .retain(|a| a["subnetId"] != id);
                save(
                    &tx,
                    ctx,
                    "route-table",
                    text(&table, "routeTableId"),
                    &table,
                )?;
            }
            for row in list(&tx, ctx, "subnet-cidr-reservation")?.iter().filter(|r| r["subnetId"] == id) {
                remove(&tx, ctx, "subnet-cidr-reservation", required(row, "subnetCidrReservationId")?)?;
            }
            remove(&tx, ctx, "subnet", id)?;
            Ok(json!({"return":true}))
        }
        "CreateSecurityGroup" => {
            let name = required(input, "GroupName")?;
            let description = required(input, "GroupDescription")?;
            let default;
            let vpc = if let Some(id) = input["VpcId"].as_str() {
                id
            } else {
                default = defaults::vpc(&tx, ctx).map_err(|error| {
                    if error.code == "DefaultVpcDoesNotExist" {
                        Error::new("VPCIdNotSpecified", "No default VPC for this user")
                    } else {
                        error
                    }
                })?;
                text(&default, "vpcId")
            };
            load(&tx, ctx, "vpc", vpc)?;
            if list(&tx, ctx, "security-group")?
                .iter()
                .any(|g| text(g, "groupName") == name && text(g, "vpcId") == vpc)
            {
                return Err(Error::new(
                    "InvalidGroup.Duplicate",
                    "Security group already exists",
                ));
            }
            let id = create_group(
                &tx,
                ctx,
                name,
                description,
                vpc,
                tags(input, "security-group")?,
            )?;
            Ok(json!({"groupId":id,"return":true}))
        }
        "DescribeSecurityGroups" => {
            let mut request = input.clone();
            let offset = values(input, "GroupId").len();
            for (index, name) in values(input, "GroupName").iter().enumerate() {
                request[format!("GroupId.{}", offset + index + 1)] =
                    json!(defaults::group(&tx, ctx, &json!({"GroupName":name}))?);
            }
            let mut groups = selected(&tx, ctx, "security-group", "GroupId", &request)?;
            let mut rules = list(&tx, ctx, "security-group-rule")?;
            peering::refresh_rules(&tx, ctx, &mut rules)?;
            for group in &mut groups {
                for (key, egress) in [("ipPermissions", false), ("ipPermissionsEgress", true)] {
                    let mut permissions: Vec<Value> = vec![];
                    for rule in rules
                        .iter()
                        .filter(|r| r["groupId"] == group["groupId"] && r["isEgress"] == egress)
                    {
                        let next = permission(rule);
                        if let Some(current) = permissions.iter_mut().find(|current| {
                            ["ipProtocol", "fromPort", "toPort"]
                                .iter()
                                .all(|key| current[*key] == next[*key])
                        }) {
                            for field in ["ipRanges", "ipv6Ranges", "groups", "prefixListIds"] {
                                current[field]
                                    .as_array_mut()
                                    .expect("permission peers")
                                    .extend(
                                        next[field]
                                            .as_array()
                                            .expect("permission peers")
                                            .iter()
                                            .cloned(),
                                    );
                            }
                        } else {
                            permissions.push(next);
                        }
                    }
                    group[key] = json!(permissions);
                }
            }
            Ok(json!({"securityGroupInfo":groups}))
        }
        "DeleteSecurityGroup" => {
            let resolved = defaults::group(&tx, ctx, input)?;
            let id = resolved.as_str();
            let group = load(&tx, ctx, "security-group", id)?;
            if text(&group, "groupName") == "default" {
                return Err(Error::new(
                    "CannotDelete",
                    "Default security groups cannot be deleted",
                ));
            }
            check_eks_dependency(&tx, ctx, "clusterSecurityGroupId", id)?;
            delete_group(&tx, ctx, id)?;
            Ok(json!({"return":true}))
        }
        "AuthorizeSecurityGroupIngress" | "AuthorizeSecurityGroupEgress" => {
            let resolved = if action.ends_with("Egress") {
                required(input, "GroupId")?.to_owned()
            } else {
                defaults::group(&tx, ctx, input)?
            };
            let group = resolved.as_str();
            let group_info = load(&tx, ctx, "security-group", group)?;
            let egress = action.ends_with("Egress");
            if egress && input.get("IpProtocol").is_some() {
                return Err(invalid("Egress rules require IpPermissions"));
            }
            let mut created = vec![];
            for mut rule in rule_requests(input)? {
                rule["securityGroupRuleId"] = json!(new_id("sgr"));
                rule["groupId"] = json!(group);
                rule["groupOwnerId"] = json!(ctx.account);
                rule["isEgress"] = json!(egress);
                rule["tagSet"] = tags(input, "security-group-rule")?;
                if let Some(reference) = rule.get_mut("referencedGroupInfo") {
                    if reference.get("userId").is_none() {
                        reference["userId"] = json!(ctx.account);
                    }
                    *reference = peering::group(&tx, ctx, text(&group_info, "vpcId"), reference)?;
                }
                if let Some(id) = rule.get("prefixListId") {
                    prefix_lists::get(
                        &tx,
                        ctx,
                        id.as_str()
                            .ok_or_else(|| invalid("Invalid prefix list ID"))?,
                    )?;
                }
                if list(&tx, ctx, "security-group-rule")?
                    .iter()
                    .any(|existing| same_rule(existing, &rule))
                {
                    return Err(Error::new(
                        "InvalidPermission.Duplicate",
                        "Security group rule already exists",
                    ));
                }
                save(
                    &tx,
                    ctx,
                    "security-group-rule",
                    text(&rule, "securityGroupRuleId"),
                    &rule,
                )?;
                created.push(rule);
            }
            Ok(json!({"return":true,"securityGroupRuleSet":created}))
        }
        "RevokeSecurityGroupIngress" | "RevokeSecurityGroupEgress" => {
            let resolved = if action.ends_with("Egress") {
                required(input, "GroupId")?.to_owned()
            } else {
                defaults::group(&tx, ctx, input)?
            };
            let group = resolved.as_str();
            let group_info = load(&tx, ctx, "security-group", group)?;
            let egress = action.ends_with("Egress");
            if egress && input.get("IpProtocol").is_some() {
                return Err(invalid("Egress rules require IpPermissions"));
            }
            let ids = values(input, "SecurityGroupRuleId");
            let rules = list(&tx, ctx, "security-group-rule")?
                .into_iter()
                .filter(|rule| rule["groupId"] == group && rule["isEgress"] == egress)
                .collect::<Vec<_>>();
            let mut revoked = BTreeMap::new();
            let mut unknown = vec![];
            if !ids.is_empty() {
                if !indexed(input, "IpPermissions").is_empty()
                    || ["IpProtocol", "FromPort", "ToPort", "CidrIp"]
                        .iter()
                        .any(|key| input.get(*key).is_some())
                {
                    return Err(invalid("Specify rule IDs or permissions, not both"));
                }
                for id in ids {
                    let rule = rules
                        .iter()
                        .find(|rule| rule["securityGroupRuleId"] == id)
                        .ok_or_else(|| missing("security-group-rule", &id))?;
                    revoked.insert(id, rule.clone());
                }
            } else {
                let is_default =
                    load(&tx, ctx, "vpc", required(&group_info, "vpcId")?)?["isDefault"] == true;
                for mut requested in rule_requests(input)? {
                    requested["groupId"] = json!(group);
                    requested["isEgress"] = json!(egress);
                    if requested.get("referencedGroupInfo").is_some()
                        && requested["referencedGroupInfo"].get("userId").is_none()
                    {
                        requested["referencedGroupInfo"]["userId"] = json!(ctx.account);
                    }
                    if let Some(rule) = rules.iter().find(|rule| same_rule(rule, &requested)) {
                        revoked.insert(text(rule, "securityGroupRuleId").to_owned(), rule.clone());
                    } else if is_default {
                        unknown.push(permission(&requested));
                    } else {
                        return Err(Error::new(
                            "InvalidPermission.NotFound",
                            "Security group rule not found",
                        ));
                    }
                }
            }
            for id in revoked.keys() {
                remove(&tx, ctx, "security-group-rule", id)?;
            }
            Ok(
                json!({"return":true,"unknownIpPermissionSet":unknown,"revokedSecurityGroupRuleSet":revoked.into_values().collect::<Vec<_>>()}),
            )
        }
        "UpdateSecurityGroupRuleDescriptionsIngress"
        | "UpdateSecurityGroupRuleDescriptionsEgress" => {
            let group = defaults::group(&tx, ctx, input)?;
            load(&tx, ctx, "security-group", &group)?;
            let egress = action.ends_with("Egress");
            let descriptions = indexed(input, "SecurityGroupRuleDescription");
            let permissions = indexed(input, "IpPermissions");
            if descriptions.is_empty() == permissions.is_empty() {
                return Err(invalid("Specify rule descriptions or IpPermissions"));
            }
            if !descriptions.is_empty() {
                for description in descriptions {
                    let id = required(&description, "SecurityGroupRuleId")?;
                    let mut rule = load(&tx, ctx, "security-group-rule", id)?;
                    if rule["groupId"] != group || rule["isEgress"] != egress {
                        return Err(missing("security-group-rule", id));
                    }
                    if let Some(value) = description.get("Description") {
                        rule["description"] = value.clone();
                    } else {
                        rule.as_object_mut().expect("rule").remove("description");
                    }
                    validate_rule_description(&rule)?;
                    save(&tx, ctx, "security-group-rule", id, &rule)?;
                }
            } else {
                let rules = list(&tx, ctx, "security-group-rule")?;
                for mut request in rule_requests(input)? {
                    request["groupId"] = json!(group);
                    request["isEgress"] = json!(egress);
                    if request.get("referencedGroupInfo").is_some()
                        && request["referencedGroupInfo"].get("userId").is_none()
                    {
                        request["referencedGroupInfo"]["userId"] = json!(ctx.account);
                    }
                    let mut rule = rules
                        .iter()
                        .find(|rule| same_rule(rule, &request))
                        .cloned()
                        .ok_or_else(|| {
                            Error::new(
                                "InvalidPermission.NotFound",
                                "Security group rule not found",
                            )
                        })?;
                    if let Some(description) = request.get("description") {
                        rule["description"] = description.clone();
                    } else {
                        rule.as_object_mut().expect("rule").remove("description");
                    }
                    save(
                        &tx,
                        ctx,
                        "security-group-rule",
                        text(&rule, "securityGroupRuleId"),
                        &rule,
                    )?;
                }
            }
            Ok(json!({"return":true}))
        }
        "ModifySecurityGroupRules" => {
            let group = required(input, "GroupId")?;
            let group_info = load(&tx, ctx, "security-group", group)?;
            let updates = indexed(input, "SecurityGroupRule");
            if updates.is_empty() {
                return Err(invalid("SecurityGroupRules is required"));
            }
            for update in updates {
                let id = required(&update, "SecurityGroupRuleId")?;
                let mut rule = load(&tx, ctx, "security-group-rule", id)?;
                if text(&rule, "groupId") != group {
                    return Err(missing("security-group-rule", id));
                }
                if let Some(value) = update.get("SecurityGroupRule.IpProtocol") {
                    rule["ipProtocol"] = value.clone();
                }
                if let Some(value) = update.get("SecurityGroupRule.Description") {
                    rule["description"] = value.clone();
                } else {
                    rule.as_object_mut().expect("rule").remove("description");
                }
                let targets = [
                    ("CidrIpv4", "cidrIpv4"),
                    ("CidrIpv6", "cidrIpv6"),
                    ("PrefixListId", "prefixListId"),
                    ("ReferencedGroupId", "referencedGroupInfo"),
                ]
                .into_iter()
                .filter_map(|(field, key)| {
                    update
                        .get(format!("SecurityGroupRule.{field}"))
                        .map(|value| (key, value))
                })
                .collect::<Vec<_>>();
                let [(key, value)] = targets.as_slice() else {
                    return Err(invalid("Specify exactly one security group rule target"));
                };
                if rule.get(*key).is_none() {
                    return Err(invalid("Cannot change the security group rule target type"));
                }
                rule[*key] = if *key == "referencedGroupInfo" {
                    let value = value.as_str().unwrap_or_default();
                    let reference = match value.split_once('/') {
                        Some((owner, id)) => json!({"groupId":id,"userId":owner}),
                        None => json!({"groupId":value}),
                    };
                    peering::group(&tx, ctx, text(&group_info, "vpcId"), &reference)?
                } else {
                    (*value).clone()
                };
                for (field, key) in [("FromPort", "fromPort"), ("ToPort", "toPort")] {
                    if let Some(value) = update.get(format!("SecurityGroupRule.{field}")) {
                        let port = value
                            .as_str()
                            .and_then(|v| v.parse::<i64>().ok())
                            .ok_or_else(|| invalid("Invalid port"))?;
                        rule[key] = json!(port);
                    }
                }
                validate_rule(&mut rule)?;
                if let Some(id) = rule.get("prefixListId") {
                    prefix_lists::get(
                        &tx,
                        ctx,
                        id.as_str()
                            .ok_or_else(|| invalid("Invalid prefix list ID"))?,
                    )?;
                }
                if list(&tx, ctx, "security-group-rule")?
                    .iter()
                    .any(|existing| {
                        text(existing, "securityGroupRuleId") != id && same_rule(existing, &rule)
                    })
                {
                    return Err(Error::new(
                        "InvalidPermission.Duplicate",
                        "Security group rule already exists",
                    ));
                }
                save(&tx, ctx, "security-group-rule", id, &rule)?;
            }
            Ok(json!({"return":true}))
        }
        "CreateNetworkInterface" => create_network_interface(&tx, ctx, input),
        "DescribeNetworkInterfaceAttribute" => {
            let id = required(input, "NetworkInterfaceId")?;
            let interface = load(&tx, ctx, "network-interface", id)?;
            let attribute = required(input, "Attribute")?;
            match attribute {
                "description" | "sourceDestCheck" => {
                    Ok(json!({"networkInterfaceId":id,attribute:{"value":interface[attribute]}}))
                }
                "groupSet" => Ok(json!({"networkInterfaceId":id,"groupSet":interface["groupSet"]})),
                "attachment" => {
                    Ok(json!({"networkInterfaceId":id,"attachment":interface["attachment"]}))
                }
                _ => Err(invalid("Unsupported network interface attribute")),
            }
        }
        "ModifyNetworkInterfaceAttribute" => {
            reject_unsupported_interface_fields(input)?;
            let id = required(input, "NetworkInterfaceId")?;
            let mut interface = load(&tx, ctx, "network-interface", id)?;
            if interface["requesterManaged"] == true {
                return Err(Error::new(
                    "OperationNotPermitted",
                    "The network interface is managed by its requesting service",
                ));
            }
            let mut changes = 0;
            if input
                .as_object()
                .into_iter()
                .flatten()
                .any(|(key, _)| key.starts_with("ConnectionTracking"))
            {
                interface["connectionTrackingConfiguration"] =
                    connection_tracking(&interface["connectionTrackingConfiguration"], input)?;
                changes += 1;
            }
            if let Some(description) = input.get("Description.Value") {
                interface["description"] = description.clone();
                changes += 1;
            }
            if let Some(check) = input["SourceDestCheck.Value"].as_str() {
                interface["sourceDestCheck"] = json!(boolean(check)?);
                changes += 1;
            }
            if let Some(enable) = input["EnablePrimaryIpv6"].as_str() {
                aws_mock::ec2_catalog::ipv6::apply_primary_ipv6(
                    &mut interface,
                    Some(boolean(enable)?),
                    None,
                )?;
                changes += 1;
            }
            let groups = values(input, "SecurityGroupId");
            if !groups.is_empty() {
                interface["groupSet"] =
                    interface_groups(&tx, ctx, text(&interface, "vpcId"), groups)?;
                changes += 1;
            }
            if changes == 0 {
                return Err(invalid("No supported network interface attribute supplied"));
            }
            if changes > 1 {
                return Err(Error::new(
                    "InvalidParameterCombination",
                    "Specify only one network interface attribute at a time",
                ));
            }
            save(&tx, ctx, "network-interface", id, &interface)?;
            if input.get("EnablePrimaryIpv6").is_some() {
                addresses::sync_interface(&tx, ctx, &interface)?;
            }
            Ok(json!({"return":true}))
        }
        "DeleteNetworkInterface" => {
            let id = required(input, "NetworkInterfaceId")?;
            let interface = load(&tx, ctx, "network-interface", id)?;
            if interface["status"] != "available" {
                return Err(Error::new(
                    "InvalidParameterValue",
                    "Network interface is in use",
                ));
            }
            addresses::release_interface(&tx, ctx, &interface)?;
            remove(&tx, ctx, "network-interface", id)?;
            update_subnet_capacity(&tx, ctx, text(&interface, "subnetId"))?;
            Ok(json!({"return":true}))
        }
        "DescribeNetworkInterfaces" => Ok(
            json!({"networkInterfaceSet":selected(&tx,ctx,"network-interface","NetworkInterfaceId",input)?}),
        ),
        "DescribeSecurityGroupRules" => {
            let mut rules = selected(
                &tx,
                ctx,
                "security-group-rule",
                "SecurityGroupRuleId",
                input,
            )?;
            peering::refresh_rules(&tx, ctx, &mut rules)?;
            Ok(json!({"securityGroupRuleSet":rules}))
        }
        "CreateInternetGateway" => {
            let id = new_id("igw");
            let gateway = json!({"internetGatewayId":id,"ownerId":ctx.account,"attachmentSet":[],"tagSet":tags(input,"internet-gateway")?});
            save(&tx, ctx, "internet-gateway", &id, &gateway)?;
            Ok(json!({"internetGateway":gateway}))
        }
        "DescribeInternetGateways" => Ok(
            json!({"internetGatewaySet":selected(&tx,ctx,"internet-gateway","InternetGatewayId",input)?}),
        ),
        "AttachInternetGateway" | "DetachInternetGateway" => {
            let id = required(input, "InternetGatewayId")?;
            let vpc = required(input, "VpcId")?;
            load(&tx, ctx, "vpc", vpc)?;
            let mut gateway = load(&tx, ctx, "internet-gateway", id)?;
            if action == "AttachInternetGateway" {
                if gateway["attachmentSet"]
                    .as_array()
                    .is_some_and(|v| !v.is_empty())
                    || list(&tx, ctx, "internet-gateway")?.iter().any(|g| {
                        g["attachmentSet"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|a| a["vpcId"] == vpc)
                    })
                {
                    return Err(Error::new(
                        "Resource.AlreadyAssociated",
                        "Internet gateway or VPC already has an attachment",
                    ));
                }
                gateway["attachmentSet"] = json!([{"vpcId":vpc,"state":"available"}]);
            } else {
                if !gateway["attachmentSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|a| a["vpcId"] == vpc)
                {
                    return Err(Error::new(
                        "Gateway.NotAttached",
                        "Internet gateway is not attached to this VPC",
                    ));
                }
                if list(&tx, ctx, "natgateway")?.iter().any(|nat| {
                    nat["vpcId"] == vpc
                        && nat["connectivityType"] == "public"
                        && nat["state"] != "deleted"
                }) {
                    return Err(Error::new(
                        "DependencyViolation",
                        "VPC has a public NAT gateway",
                    ));
                }
                if list(&tx, ctx, "network-interface")?.iter().any(|eni| {
                    eni["vpcId"] == vpc
                        && (eni["association"]["allocationId"].is_string()
                            || eni["privateIpAddressesSet"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .any(|ip| ip["association"]["allocationId"].is_string()))
                }) {
                    return Err(Error::new(
                        "DependencyViolation",
                        "VPC has associated Elastic IP addresses",
                    ));
                }
                gateway["attachmentSet"] = json!([]);
            }
            save(&tx, ctx, "internet-gateway", id, &gateway)?;
            Ok(json!({"return":true}))
        }
        "DeleteInternetGateway" => {
            let id = required(input, "InternetGatewayId")?;
            let gateway = load(&tx, ctx, "internet-gateway", id)?;
            if gateway["attachmentSet"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "Internet gateway is still attached to a VPC",
                ));
            }
            remove(&tx, ctx, "internet-gateway", id)?;
            Ok(json!({"return":true}))
        }
        "CreateRouteTable" => {
            let vpc_id = required(input, "VpcId")?;
            let vpc = load(&tx, ctx, "vpc", vpc_id)?;
            let id = new_id("rtb");
            let mut table = json!({"routeTableId":id,"vpcId":vpc_id,"ownerId":ctx.account,"routeSet":[{"destinationCidrBlock":vpc["cidrBlock"],"gatewayId":"local","state":"active","origin":"CreateRouteTable"}],"associationSet":[],"propagatingVgwSet":[],"tagSet":tags(input,"route-table")?});
            table["routeSet"]
                .as_array_mut()
                .expect("routes")
                .extend(ipv6::routes(&vpc));
            save(&tx, ctx, "route-table", &id, &table)?;
            Ok(json!({"routeTable":table}))
        }
        "DeleteRouteTable" => {
            let id = required(input, "RouteTableId")?;
            let table = load(&tx, ctx, "route-table", id)?;
            if table["associationSet"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
            {
                return Err(Error::new(
                    "DependencyViolation",
                    "Route table has associations",
                ));
            }
            for mut endpoint in list(&tx, ctx, "vpc-endpoint")? {
                endpoint["routeTableIdSet"]
                    .as_array_mut()
                    .expect("endpoint routes")
                    .retain(|table| table != id);
                save(
                    &tx,
                    ctx,
                    "vpc-endpoint",
                    text(&endpoint, "vpcEndpointId"),
                    &endpoint,
                )?;
            }
            remove(&tx, ctx, "route-table", id)?;
            Ok(json!({"return":true}))
        }
        "AssociateRouteTable" => {
            if input.get("GatewayId").is_some() {
                return Err(Error::unsupported("Gateway route table associations"));
            }
            let id = required(input, "RouteTableId")?;
            let subnet_id = required(input, "SubnetId")?;
            let mut table = load(&tx, ctx, "route-table", id)?;
            let subnet = load(&tx, ctx, "subnet", subnet_id)?;
            if table["vpcId"] != subnet["vpcId"] {
                return Err(invalid(
                    "Subnet and route table must belong to the same VPC",
                ));
            }
            if list(&tx, ctx, "route-table")?.iter().any(|table| {
                table["associationSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|a| a["subnetId"] == subnet_id)
            }) {
                return Err(Error::new(
                    "Resource.AlreadyAssociated",
                    "Subnet already has an explicit route table association",
                ));
            }
            let association = new_id("rtbassoc");
            table["associationSet"].as_array_mut().expect("route associations").push(json!({"routeTableAssociationId":association,"routeTableId":id,"subnetId":subnet_id,"main":false,"associationState":{"state":"associated"}}));
            save(&tx, ctx, "route-table", id, &table)?;
            Ok(json!({"associationId":association,"associationState":{"state":"associated"}}))
        }
        "DisassociateRouteTable" | "ReplaceRouteTableAssociation" => {
            let id = required(input, "AssociationId")?;
            let (mut previous, mut association) = list(&tx, ctx, "route-table")?
                .into_iter()
                .find_map(|table| {
                    let association = table["associationSet"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|a| a["routeTableAssociationId"] == id)
                        .cloned();
                    association.map(|a| (table, a))
                })
                .ok_or_else(|| {
                    Error::new(
                        "InvalidAssociationID.NotFound",
                        "Route table association does not exist",
                    )
                })?;
            if action == "DisassociateRouteTable" && association["main"] == true {
                return Err(Error::new(
                    "InvalidParameterValue",
                    "Cannot disassociate the main route table",
                ));
            }
            previous["associationSet"]
                .as_array_mut()
                .expect("route associations")
                .retain(|a| a["routeTableAssociationId"] != id);
            save(
                &tx,
                ctx,
                "route-table",
                text(&previous, "routeTableId"),
                &previous,
            )?;
            if action == "ReplaceRouteTableAssociation" {
                let target_id = required(input, "RouteTableId")?;
                let mut target = load(&tx, ctx, "route-table", target_id)?;
                if target["vpcId"] != previous["vpcId"] {
                    return Err(invalid("Route tables must belong to the same VPC"));
                }
                let new_id = new_id("rtbassoc");
                association["routeTableAssociationId"] = json!(new_id);
                association["routeTableId"] = json!(target_id);
                target["associationSet"]
                    .as_array_mut()
                    .expect("route associations")
                    .push(association);
                save(&tx, ctx, "route-table", target_id, &target)?;
                Ok(json!({"newAssociationId":new_id,"associationState":{"state":"associated"}}))
            } else {
                Ok(json!({"return":true}))
            }
        }
        "CreateRoute" | "ReplaceRoute" | "DeleteRoute" => {
            let id = required(input, "RouteTableId")?;
            let mut table = load(&tx, ctx, "route-table", id)?;
            if [
                "DestinationCidrBlock",
                "DestinationIpv6CidrBlock",
                "DestinationPrefixListId",
            ]
            .iter()
            .filter(|key| input.get(**key).is_some())
            .count()
                != 1
            {
                return Err(invalid("Exactly one route destination is required"));
            }
            let (destination_key, destination, networks) =
                if let Some(prefix) = input["DestinationPrefixListId"].as_str() {
                    let networks = prefix_lists::cidrs(&tx, ctx, prefix)?
                        .iter()
                        .map(|value| {
                            value
                                .as_str()
                                .unwrap_or_default()
                                .parse::<IpNet>()
                                .map_err(|_| invalid("Invalid prefix list CIDR"))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    ("destinationPrefixListId", prefix.to_owned(), networks)
                } else if let Some(cidr) = input["DestinationIpv6CidrBlock"].as_str() {
                    let network = cidr
                        .parse::<ipnet::Ipv6Net>()
                        .map_err(|_| invalid("Invalid route destination IPv6 CIDR"))?
                        .trunc();
                    (
                        "destinationIpv6CidrBlock",
                        network.to_string(),
                        vec![network.into()],
                    )
                } else {
                    let network = required(input, "DestinationCidrBlock")?
                        .parse::<Ipv4Net>()
                        .map_err(|_| invalid("Invalid route destination CIDR"))?
                        .trunc();
                    (
                        "destinationCidrBlock",
                        network.to_string(),
                        vec![network.into()],
                    )
                };
            let existing = table["routeSet"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|r| r[destination_key] == destination);
            if existing.is_some_and(|r| text(r, "gatewayId").starts_with("vpce-")) {
                return Err(Error::new(
                    "OperationNotPermitted",
                    "Change gateway endpoint routes through the endpoint association APIs",
                ));
            }
            let local = existing.is_some_and(|r| r["origin"] == "CreateRouteTable");
            if local && action == "DeleteRoute" {
                return Err(invalid("cannot remove local route"));
            }
            if action == "CreateRoute" && existing.is_some() {
                return Err(Error::new(
                    "RouteAlreadyExists",
                    "A route with this destination already exists",
                ));
            }
            if action != "CreateRoute" && existing.is_none() {
                return Err(Error::new("InvalidRoute.NotFound", "Route does not exist"));
            }
            let route = if action == "DeleteRoute" {
                None
            } else {
                let supplied = [
                    "GatewayId",
                    "NetworkInterfaceId",
                    "NatGatewayId",
                    "InstanceId",
                    "VpcPeeringConnectionId",
                    "TransitGatewayId",
                    "EgressOnlyInternetGatewayId",
                    "VpcEndpointId",
                    "LocalGatewayId",
                    "CarrierGatewayId",
                    "CoreNetworkArn",
                    "OdbNetworkArn",
                ]
                .into_iter()
                .filter(|field| input.get(*field).is_some())
                .collect::<Vec<_>>();
                let restore = input["LocalTarget"]
                    .as_str()
                    .map(boolean)
                    .transpose()?
                    .unwrap_or(false);
                if supplied.len() + usize::from(restore) != 1 {
                    return Err(invalid("Exactly one route target is required"));
                }
                if restore && (action != "ReplaceRoute" || !local) {
                    return Err(invalid(
                        "LocalTarget can only restore an existing VPC local route",
                    ));
                }
                let field = if restore { "LocalTarget" } else { supplied[0] };
                let target = if restore {
                    "local"
                } else {
                    required(input, field)?
                };
                for network in networks {
                    validate_route_network(&tx, ctx, &table, network, field, local)?;
                }
                let key = match field {
                    "LocalTarget" => "gatewayId",
                    "GatewayId" => {
                        let gateway = load(&tx, ctx, "internet-gateway", target)?;
                        if !gateway["attachmentSet"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|a| a["vpcId"] == table["vpcId"])
                        {
                            return Err(invalid(
                                "Internet gateway is not attached to this route table's VPC",
                            ));
                        }
                        "gatewayId"
                    }
                    "TransitGatewayId" => {
                        load(&tx, ctx, "transit-gateway", target)?;
                        if !transit_routes::attached(&tx, ctx, target, text(&table, "vpcId"))? {
                            return Err(invalid("Transit gateway is not attached to this route table's VPC"));
                        }
                        "transitGatewayId"
                    }
                    "VpcPeeringConnectionId" => {
                        let connection = load(&tx, ctx, "vpc-peering-connection", target)?;
                        peering::remote(ctx, &connection, text(&table, "vpcId"))?;
                        "vpcPeeringConnectionId"
                    }
                    "EgressOnlyInternetGatewayId" => {
                        if destination_key == "destinationCidrBlock"
                            || (destination_key == "destinationPrefixListId"
                                && prefix_lists::get(&tx, ctx, &destination)?["addressFamily"] != "IPv6")
                        {
                            return Err(invalid("Egress-only internet gateways require an IPv6 destination"));
                        }
                        let gateway = load(&tx, ctx, "egress-only-internet-gateway", target)?;
                        if !gateway["attachmentSet"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|a| a["vpcId"] == table["vpcId"] && a["state"] == "attached")
                        {
                            return Err(invalid("Egress-only internet gateway is not attached to this route table's VPC"));
                        }
                        "egressOnlyInternetGatewayId"
                    }
                    "NatGatewayId" => {
                        let gateway = load(&tx, ctx, "natgateway", target)?;
                        if gateway["vpcId"] != table["vpcId"] || gateway["state"] != "available" {
                            return Err(invalid(
                                "NAT gateway must be available in the route table's VPC",
                            ));
                        }
                        "natGatewayId"
                    }
                    "InstanceId" => "instanceId",
                    "NetworkInterfaceId" => {
                        let interface = load(&tx, ctx, "network-interface", target)?;
                        if interface["vpcId"] != table["vpcId"] {
                            return Err(invalid(
                                "Network interface and route table must belong to the same VPC",
                            ));
                        }
                        "networkInterfaceId"
                    }
                    _ => return Err(Error::unsupported(field)),
                };
                let mut route = json!({destination_key:destination,key:target,"state":"active","origin":if local {"CreateRouteTable"} else {"CreateRoute"}});
                if field == "InstanceId" {
                    let instance = load(&tx, ctx, "instance", target)?;
                    if instance["vpcId"] != table["vpcId"] {
                        return Err(invalid("Instance and route table must belong to the same VPC"));
                    }
                    if !matches!(
                        text(&instance["instanceState"], "name"),
                        "pending" | "running" | "stopping" | "stopped"
                    ) {
                        return Err(Error::new(
                            "IncorrectInstanceState",
                            "The instance is not a valid route target",
                        ));
                    }
                    let interfaces = list(&tx, ctx, "network-interface")?
                        .into_iter()
                        .filter(|interface| {
                            interface["attachment"]["instanceId"] == target
                                && interface["attachment"]["status"] == "attached"
                        })
                        .collect::<Vec<_>>();
                    if interfaces.len() != 1 {
                        return Err(invalid("An instance route target must have exactly one attached network interface"));
                    }
                    route["networkInterfaceId"] = interfaces[0]["networkInterfaceId"].clone();
                    route["instanceOwnerId"] = json!(ctx.account);
                }
                Some(route)
            };
            let routes = table["routeSet"].as_array_mut().expect("table routes");
            routes.retain(|r| r[destination_key] != destination);
            if let Some(route) = route {
                routes.push(route);
            }
            save(&tx, ctx, "route-table", id, &table)?;
            Ok(json!({"return":true}))
        }
        "DescribeRouteTables" => {
            let mut tables = selected(&tx, ctx, "route-table", "RouteTableId", input)?;
            for table in &mut tables {
                let vpc = table["vpcId"].clone();
                for route in table["routeSet"].as_array_mut().expect("table routes") {
                    let active = if route["instanceId"].is_string() {
                        instance_route_active(&tx, ctx, route)?
                    } else if let Some(id) = route["vpcPeeringConnectionId"].as_str() {
                        load(&tx, ctx, "vpc-peering-connection", id).is_ok_and(|connection| {
                            connection["status"]["code"] == "active"
                                && peering::remote(
                                    ctx,
                                    &connection,
                                    vpc.as_str().unwrap_or_default(),
                                )
                                .is_ok()
                        })
                    } else if let Some(id) = route["egressOnlyInternetGatewayId"].as_str() {
                        load(&tx, ctx, "egress-only-internet-gateway", id).is_ok_and(|g| {
                            g["attachmentSet"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .any(|a| a["vpcId"] == vpc && a["state"] == "attached")
                        })
                    } else if let Some(id) = route["transitGatewayId"].as_str() {
                        transit_routes::attached(&tx, ctx, id, vpc.as_str().unwrap_or_default())?
                    } else if let Some(id) = route["natGatewayId"].as_str() {
                        load(&tx, ctx, "natgateway", id).is_ok_and(|g| g["state"] == "available")
                    } else if let Some(id) = route["networkInterfaceId"].as_str() {
                        load(&tx, ctx, "network-interface", id).is_ok()
                    } else if let Some(id) = route["gatewayId"].as_str().filter(|id| *id != "local")
                    {
                        if id.starts_with("vpce-") {
                            load(&tx, ctx, "vpc-endpoint", id)
                                .is_ok_and(|e| e["state"] == "available")
                        } else {
                            load(&tx, ctx, "internet-gateway", id).is_ok_and(|g| {
                                g["attachmentSet"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .any(|a| a["vpcId"] == vpc)
                            })
                        }
                    } else {
                        true
                    };
                    route["state"] = json!(if active { "active" } else { "blackhole" });
                }
            }
            Ok(json!({"routeTableSet":tables}))
        }
        "DescribeTags" => {
            use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
            let limit = input["MaxResults"]
                .as_str()
                .map(|value| {
                    value
                        .parse::<usize>()
                        .ok()
                        .filter(|n| (5..=1000).contains(n))
                        .ok_or_else(|| {
                            Error::new("InvalidMaxResults", "MaxResults must be between 5 and 1000")
                        })
                })
                .transpose()?
                .unwrap_or(1000);
            let mut query = input.clone();
            query.as_object_mut().expect("request").remove("NextToken");
            query.as_object_mut().expect("request").remove("MaxResults");
            let scope =
                json!({"account":ctx.account,"region":ctx.region,"operation":"DescribeTags","query":query});
            let offset = if let Some(token) = input["NextToken"].as_str() {
                let bad = || Error::new("InvalidNextToken", "Invalid tag continuation token");
                let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?;
                let cursor: Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
                if cursor["scope"] != scope {
                    return Err(bad());
                }
                usize::try_from(
                    cursor["offset"]
                        .as_u64()
                        .filter(|n| *n > 0)
                        .ok_or_else(bad)?,
                )
                .map_err(|_| bad())?
            } else {
                0
            };
            let filters = indexed(input, "Filter");
            let exact_ids = filters
                .iter()
                .filter(|filter| text(filter, "Name") == "resource-id")
                .find_map(|filter| {
                    let ids = values(filter, "Value");
                    ids.iter()
                        .all(|id| !id.contains(['*', '?', '[', ']']))
                        .then(|| ids.into_iter().collect::<std::collections::BTreeSet<_>>())
                });
            let rows = if let Some(ids) = exact_ids {
                // Resource IDs supply their kind, so exact filters use the existing primary key.
                let mut statement = tx.prepare("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4")?;
                let mut rows = Vec::new();
                for id in ids {
                    if let Ok(kind) = kind_for_id(&id) {
                        let document: Option<String> = statement
                            .query_row(params![ctx.account, ctx.region, kind, id], |row| row.get(0))
                            .optional()?;
                        if let Some(document) = document {
                            rows.push((kind.to_owned(), id, document));
                        }
                    }
                }
                rows
            } else {
                let mut statement = tx.prepare(
                    "SELECT kind,id,document FROM ec2_resources WHERE account=?1 AND region=?2 ORDER BY id",
                )?;
                statement
                    .query_map(params![ctx.account, ctx.region], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut found = vec![];
            for (kind, id, document) in rows {
                let document: Value = serde_json::from_str(&document)?;
                if kind == "image" && document["imageState"] == "deregistered" {
                    continue;
                }
                for tag in document["tagSet"].as_array().into_iter().flatten() {
                    found.push(
                        json!({"resourceId":id,"resourceType":kind,"key":tag["key"],"value":tag["value"]}),
                    );
                }
            }
            for filter in filters {
                let name = required(&filter, "Name")?;
                let tag_key = name.strip_prefix("tag:");
                let key = match name {
                    "resource-id" => "resourceId",
                    "resource-type" => "resourceType",
                    "key" => "key",
                    "value" => "value",
                    _ if tag_key.is_some() => "value",
                    _ => return Err(invalid("Unknown tag filter")),
                };
                let patterns = values(&filter, "Value")
                    .into_iter()
                    .map(|pattern| {
                        glob::Pattern::new(&pattern).map_err(|_| invalid("Invalid tag filter pattern"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                found.retain(|tag| {
                    tag_key.is_none_or(|key| text(tag, "key") == key)
                        && patterns
                            .iter()
                            .any(|pattern| pattern.matches(text(tag, key)))
                });
            }
            let more = found.len().saturating_sub(offset) > limit;
            let mut result =
                json!({"tagSet":found.into_iter().skip(offset).take(limit).collect::<Vec<_>>()});
            if more {
                result["nextToken"] = json!(
                    URL_SAFE_NO_PAD.encode(json!({"scope":scope,"offset":offset + limit}).to_string())
                );
            }
            Ok(result)
        }
        "CreateTags" | "DeleteTags" => aws_mock::ec2_catalog::change_tags(&tx, ctx, action, input),
        "DescribeRegions" => {
            if let Some(value) = input["AllRegions"].as_str() {
                boolean(value)?;
            }
            let partition = ctx.partition();
            let (names, suffix) = ctx.regions();
            let selected = values(input, "RegionName");
            for name in &selected {
                if !names.contains(&name.as_str()) {
                    return Err(invalid(&format!(
                        "Unknown region {name} in partition {partition}"
                    )));
                }
            }
            // All catalog regions are enabled locally; there is no account opt-in state.
            let mut regions = names.into_iter()
                .filter(|name| selected.is_empty() || selected.iter().any(|selected| selected == name))
                .map(|name| json!({
                    "regionName": name,
                    "regionEndpoint": format!("ec2.{name}.{suffix}"),
                    "optInStatus": if partition != "aws" || Context::DEFAULT_REGIONS.contains(&name) { "opt-in-not-required" } else { "opted-in" },
                }))
                .collect::<Vec<_>>();
            for filter in indexed(input, "Filter") {
                let name = required(&filter, "Name")?;
                let field = match name {
                    "region-name" => "regionName",
                    "endpoint" => "regionEndpoint",
                    "opt-in-status" => "optInStatus",
                    _ => return Err(invalid(&format!("Unsupported filter {name}"))),
                };
                let patterns = values(&filter, "Value")
                    .into_iter()
                    .map(|pattern| {
                        glob::Pattern::new(&pattern).map_err(|_| invalid("Invalid filter pattern"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                regions.retain(|region| {
                    patterns
                        .iter()
                        .any(|pattern| pattern.matches(text(region, field)))
                });
            }
            Ok(json!({"regionInfo":regions}))
        }
        "DescribeAvailabilityZones" => {
            let mut zones=(b'a'..=b'f').map(|letter| { let name=format!("{}{}",ctx.region,letter as char); json!({"zoneName":name,"zoneId":zone_id(&name),"zoneType":"availability-zone","regionName":ctx.region,"state":"available","optInStatus":"opt-in-not-required","groupName":ctx.region,"networkBorderGroup":ctx.region}) }).collect::<Vec<_>>();
            let names = values(input, "ZoneName");
            let ids = values(input, "ZoneId");
            for (field, requested) in [("zoneName", &names), ("zoneId", &ids)] {
                for value in requested {
                    if !zones.iter().any(|zone| zone[field] == *value) {
                        return Err(invalid(&format!(
                            "Unknown availability zone {value} in {}",
                            ctx.region
                        )));
                    }
                }
            }
            zones.retain(|zone| {
                (names.is_empty() || names.iter().any(|name| zone["zoneName"] == *name))
                    && (ids.is_empty() || ids.iter().any(|id| zone["zoneId"] == *id))
            });
            for filter in indexed(input, "Filter") {
                let name = required(&filter, "Name")?;
                let field = match name {
                    "zone-name" => "zoneName",
                    "zone-id" => "zoneId",
                    "region-name" => "regionName",
                    "zone-type" => "zoneType",
                    "state" => "state",
                    "opt-in-status" => "optInStatus",
                    "group-name" => "groupName",
                    "network-border-group" => "networkBorderGroup",
                    "group-long-name" => "groupLongName",
                    "parent-zone-id" => "parentZoneId",
                    "parent-zone-name" => "parentZoneName",
                    "message" => "message",
                    _ => return Err(invalid(&format!("Unsupported filter {name}"))),
                };
                let patterns = values(&filter, "Value")
                    .into_iter()
                    .map(|pattern| {
                        glob::Pattern::new(&pattern).map_err(|_| invalid("Invalid filter pattern"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                zones.retain(|zone| {
                    zone[field]
                        .as_str()
                        .is_some_and(|value| patterns.iter().any(|pattern| pattern.matches(value)))
                });
            }
            Ok(json!({"availabilityZoneInfo":zones}))
        }
        _ => Err(Error::unsupported(action)),
    }?;
    tx.commit()?;
    if action == "UnassignIpv6Addresses" {
        for address in result["unassignedIpv6Addresses"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if let Some(address) = address.as_str().and_then(|ip| ip.parse().ok()) {
                app.instances.network.invalidate_address(
                    ctx,
                    text(&result, "networkInterfaceId"),
                    address,
                );
            }
        }
    }
    Ok(result)
}

fn zone_id(zone: &str) -> String {
    let region = zone.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let parts: Vec<_> = region.split('-').collect();
    let prefix = if parts.len() == 3 {
        format!("{}{}{}", parts[0], &parts[1][..1], parts[2])
    } else {
        region.replace('-', "")
    };
    let suffix = zone
        .as_bytes()
        .last()
        .map(|b| b.saturating_sub(b'a') + 1)
        .unwrap_or(1);
    format!("{prefix}-az{suffix}")
}
fn selected(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id_prefix: &str,
    input: &Value,
) -> Result<Vec<Value>, Error> {
    let ids = values(input, id_prefix);
    let names = if kind == "key-pair" { values(input, "KeyName") } else { Vec::new() };
    let mut rows = if ids.is_empty() && !names.is_empty() {
        let mut rows = names.iter().map(|name| keypairs::by_name(db, ctx, name)).collect::<Result<Vec<_>, _>>()?;
        rows.sort_by(|a, b| text(a, "keyPairId").cmp(text(b, "keyPairId")));
        rows
    } else if ids.is_empty() {
        list(db, ctx, kind)?
    } else if kind == "egress-only-internet-gateway" {
        list(db, ctx, kind)?
            .into_iter()
            .filter(|row| ids.iter().any(|id| row["egressOnlyInternetGatewayId"] == *id))
            .collect()
    } else {
        ids.iter()
            .map(|id| load(db, ctx, kind, id))
            .collect::<Result<Vec<_>, _>>()?
    };
    for row in &mut rows {
        aws_mock::ec2_catalog::refresh_dns(db, ctx, kind, row)?;
    }
    if kind == "instance" {
        for row in &mut rows {
            if let Some(interface) = row["networkInterfaceSet"]
                .as_array()
                .and_then(|interfaces| interfaces.first())
            {
                row["groupSet"] = load(
                    db,
                    ctx,
                    "network-interface",
                    text(interface, "networkInterfaceId"),
                )?["groupSet"]
                    .clone();
            }
        }
    }
    for filter in indexed(input, "Filter") {
        let name = required(&filter, "Name")?;
        let patterns = values(&filter, "Value")
            .into_iter()
            .map(|v| glob::Pattern::new(&v).map_err(|_| invalid("Invalid filter pattern")))
            .collect::<Result<Vec<_>, _>>()?;
        let key = match name {
            "transit-gateway-id" => "transitGatewayId",
            "transit-gateway-route-table-id" => "transitGatewayRouteTableId",
            "default-association-route-table" => "defaultAssociationRouteTable",
            "default-propagation-route-table" => "defaultPropagationRouteTable",
            name if kind == "transit-gateway" && name.starts_with("options.") => match name {
                "options.amazon-side-asn" => "amazonSideAsn",
                "options.association-default-route-table-id" => "associationDefaultRouteTableId",
                "options.propagation-default-route-table-id" => "propagationDefaultRouteTableId",
                "options.auto-accept-shared-attachments" => "autoAcceptSharedAttachments",
                "options.default-route-table-association" => "defaultRouteTableAssociation",
                "options.default-route-table-propagation" => "defaultRouteTablePropagation",
                "options.dns-support" => "dnsSupport",
                "options.vpn-ecmp-support" => "vpnEcmpSupport",
                _ => return Err(invalid("Unsupported transit gateway option filter")),
            },
            "fleet-id" if kind == "fleet" => "fleetId",
            "fleet-state" if kind == "fleet" => "fleetState",
            "type" if kind == "fleet" => "type",
            "activity-status" if kind == "fleet" => "activityStatus",
            "instance-lifecycle" if kind == "instance" => "instanceLifecycle",
            "vpc-peering-connection-id" if kind == "vpc-peering-connection" => {
                "vpcPeeringConnectionId"
            }
            "status-code" if kind == "vpc-peering-connection" => "status.code",
            "status-message" if kind == "vpc-peering-connection" => "status.message",
            "expiration-time" if kind == "vpc-peering-connection" => "expirationTime",
            "accepter-vpc-info.cidr-block" if kind == "vpc-peering-connection" => {
                "accepterVpcInfo.cidrBlock"
            }
            "accepter-vpc-info.owner-id" if kind == "vpc-peering-connection" => {
                "accepterVpcInfo.ownerId"
            }
            "accepter-vpc-info.vpc-id" if kind == "vpc-peering-connection" => {
                "accepterVpcInfo.vpcId"
            }
            "accepter-vpc-info.region" if kind == "vpc-peering-connection" => {
                "accepterVpcInfo.region"
            }
            "requester-vpc-info.cidr-block" if kind == "vpc-peering-connection" => {
                "requesterVpcInfo.cidrBlock"
            }
            "requester-vpc-info.owner-id" if kind == "vpc-peering-connection" => {
                "requesterVpcInfo.ownerId"
            }
            "requester-vpc-info.vpc-id" if kind == "vpc-peering-connection" => {
                "requesterVpcInfo.vpcId"
            }
            "requester-vpc-info.region" if kind == "vpc-peering-connection" => {
                "requesterVpcInfo.region"
            }

            "allocation-id" if kind == "elastic-ip" => "allocationId",
            "association-id" if kind == "elastic-ip" => "associationId",
            "public-ip" if kind == "elastic-ip" => "publicIp",
            "domain" if kind == "elastic-ip" => "domain",
            "network-border-group" if kind == "elastic-ip" => "networkBorderGroup",
            "public-ipv4-pool" if kind == "elastic-ip" => "publicIpv4Pool",
            "private-ip-address" if kind == "elastic-ip" => "privateIpAddress",
            "network-interface-owner-id" if kind == "elastic-ip" => "networkInterfaceOwnerId",
            "nat-gateway-id" if kind == "natgateway" => "natGatewayId",
            "connectivity-type" if kind == "natgateway" => "connectivityType",
            "service-id" if kind == "vpc-endpoint-service" => "serviceId",
            "service-name" if kind == "vpc-endpoint-service" => "serviceName",
            "service-state" if kind == "vpc-endpoint-service" => "serviceState",
            "flow-log-id" if kind == "flow-log" => "flowLogId",
            "resource-id" if kind == "flow-log" => "resourceId",
            "traffic-type" if kind == "flow-log" => "trafficType",
            "flow-log-status" if kind == "flow-log" => "flowLogStatus",
            "deliver-log-status" if kind == "flow-log" => "deliverLogsStatus",
            "log-group-name" if kind == "flow-log" => "logGroupName",
            "log-destination-type" if kind == "flow-log" => "logDestinationType",
            "vpc-endpoint-id" if kind == "vpc-endpoint" => "vpcEndpointId",
            "vpc-endpoint-type" if kind == "vpc-endpoint" => "vpcEndpointType",
            "vpc-endpoint-state" if kind == "vpc-endpoint" => "state",
            "service-region" if kind == "vpc-endpoint" => "serviceRegion",
            "ip-address-type" if kind == "vpc-endpoint" => "ipAddressType",
            "service-name" if kind == "vpc-endpoint" => "serviceName",
            "dhcp-options-id" => "dhcpOptionsId",
            "key" | "value" | "tag-value" if kind == "dhcp-options" => name,
            "ipv6-cidr-block-association.ipv6-cidr-block"
            | "ipv6-cidr-block-association.association-id"
            | "ipv6-cidr-block-association.state"
                if matches!(kind, "vpc" | "subnet") =>
            {
                name
            }
            "assign-ipv6-address-on-creation" if kind == "subnet" => "assignIpv6AddressOnCreation",
            "vpc-id" => "vpcId",
            "subnet-id" => "subnetId",
            "network-interface-id" => "networkInterfaceId",
            "instance-id" => "instanceId",
            "instance-type" => "instanceType",
            "capacity-reservation-fleet-id" => "capacityReservationFleetId",
            "allocation-strategy" if kind == "capacity-reservation-fleet" => "allocationStrategy",
            "capacity-reservation-id" => "capacityReservationId",
            "instance-platform" if kind == "capacity-reservation" => "instancePlatform",
            "instance-match-criteria" if matches!(kind, "capacity-reservation" | "capacity-reservation-fleet") => "instanceMatchCriteria",
            "tenancy" if matches!(kind, "capacity-reservation" | "capacity-reservation-fleet") => "tenancy",
            "end-date-type" if kind == "capacity-reservation" => "endDateType",
            "outpost-arn" if matches!(kind, "capacity-reservation" | "subnet" | "network-interface") => "outpostArn",
            "launch-template-id" => "launchTemplateId",
            "launch-template-name" => "launchTemplateName",
            "image-id" => "imageId",
            "key-name" => "keyName",
            "key-pair-id" if kind == "key-pair" => "keyPairId",
            "fingerprint" if kind == "key-pair" => "keyFingerprint",
            "key-type" if kind == "key-pair" => "keyType",
            "volume-id" => "volumeId",
            "volume-type" if kind == "volume" => "volumeType",
            "size" if kind == "volume" => name,
            "encrypted" if matches!(kind, "volume" | "snapshot") => name,
            "volume-size" if kind == "snapshot" => "volumeSize",
            "start-time" if kind == "snapshot" => "startTime",
            "progress" if kind == "snapshot" => name,
            "storage-tier" if kind == "snapshot" => "storageTier",
            "snapshot-id" if matches!(kind, "volume" | "snapshot") => "snapshotId",
            "attachment.instance-id" | "attachment.device" | "attachment.status"
                if kind == "volume" =>
            {
                name
            }
            "instance-state-name" => "instanceState.name",
            "monitoring-state" if kind == "instance" => "monitoring.state",
            "ipv6-addresses.ipv6-address" if kind == "network-interface" => {
                "ipv6AddressesSet.ipv6Address"
            }
            "private-ip-address" => "privateIpAddress",
            "dns-name" if kind == "instance" => "dnsName",
            "private-dns-name" if matches!(kind, "instance" | "network-interface") => {
                "privateDnsName"
            }
            "ip-address" if kind == "instance" => "ipAddress",
            "association.public-dns-name" if kind == "network-interface" => {
                "association.publicDnsName"
            }
            "status" => "status",
            "description" => "description",
            "interface-type" => "interfaceType",
            "instance.group-id" if kind == "instance" => "groupId",
            "instance.group-name" if kind == "instance" => "groupName",
            "group-arn" if kind == "placement-group" => "groupArn",
            "strategy" if kind == "placement-group" => "strategy",
            "spread-level" if kind == "placement-group" => "spreadLevel",
            "reservationType" if kind == "subnet-cidr-reservation" => "reservationType",
            "group-id" => "groupId",
            "group-name" => "groupName",
            "cidr" | "cidr-block" => "cidrBlock",
            "availability-zone" | "availabilityZone" => "availabilityZone",
            "availability-zone-id" | "availabilityZoneId" => "availabilityZoneId",
            "is-default" | "default" | "isDefault" => "isDefault",
            "default-for-az" | "defaultForAz" => "defaultForAz",
            "map-public-ip-on-launch" => "mapPublicIpOnLaunch",
            "state" => "state",
            "owner-id" => "ownerId",
            "route-table-id" => "routeTableId",
            "route.destination-cidr-block" if kind == "route-table" => {
                "routeSet.destinationCidrBlock"
            }
            "route.destination-ipv6-cidr-block" if kind == "route-table" => {
                "routeSet.destinationIpv6CidrBlock"
            }
            "route.destination-prefix-list-id" if kind == "route-table" => {
                "routeSet.destinationPrefixListId"
            }
            "route.instance-id" if kind == "route-table" => "routeSet.instanceId",
            "route.instance-owner-id" if kind == "route-table" => "routeSet.instanceOwnerId",
            "route.network-interface-id" if kind == "route-table" => "routeSet.networkInterfaceId",
            "network-acl-id" => "networkAclId",
            "is-egress" => "isEgress",
            "security-group-rule-id" => "securityGroupRuleId",
            "association.association-id" if kind == "network-acl" => {
                "association.network-acl-association-id"
            }
            "association.main"
            | "association.subnet-id"
            | "association.network-acl-association-id"
            | "association.network-acl-id"
            | "association.route-table-association-id"
            | "attachment.vpc-id"
            | "attachment.state" => name,
            "internet-gateway-id" => "internetGatewayId",
            "egress-only-internet-gateway-id" if kind == "egress-only-internet-gateway" => {
                "egressOnlyInternetGatewayId"
            }
            "tag-value" if kind == "egress-only-internet-gateway" => name,
            "tag-key" => "tag-key",
            _ if name.starts_with("tag:") => name,
            _ => {
                return Err(Error::new(
                    "InvalidParameterValue",
                    format!("Unsupported filter {name}"),
                ));
            }
        };
        rows.retain(|row| {
            let candidates: Vec<String> = if kind == "transit-gateway" && name.starts_with("options.") {
                let value = &row["options"][key];
                vec![value.as_str().map(str::to_owned).unwrap_or_else(|| value.to_string())]
            } else if let Some(tag) = key.strip_prefix("tag:") {
                row["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|t| text(t, "key") == tag)
                    .map(|t| text(t, "value").into())
                    .collect()
            } else if matches!(key, "key" | "value") && kind == "dhcp-options" {
                row["dhcpConfigurationSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .flat_map(|entry| {
                        if key == "key" {
                            vec![text(entry, "key").to_owned()]
                        } else {
                            entry["valueSet"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .map(|v| text(v, "value").to_owned())
                                .collect()
                        }
                    })
                    .collect()
            } else if key == "tag-value" {
                row["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|t| text(t, "value").to_owned())
                    .collect()
            } else if key == "tag-key" {
                row["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|t| text(t, "key").into())
                    .collect()
            } else if kind == "vpc-peering-connection" && key.contains('.') {
                let (side, field) = key.split_once('.').expect("peering filter");
                vec![text(&row[side], field).to_owned()]
            } else if let Some(field) = key.strip_prefix("ipv6-cidr-block-association.") {
                row["ipv6CidrBlockAssociationSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|a| {
                        match field {
                            "state" => text(&a["ipv6CidrBlockState"], "state"),
                            "association-id" => text(a, "associationId"),
                            _ => text(a, "ipv6CidrBlock"),
                        }
                        .to_owned()
                    })
                    .collect()
            } else if let Some(field) = key.strip_prefix("routeSet.") {
                row["routeSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|route| route[field].as_str().map(str::to_owned))
                    .collect()
            } else if key == "ipv6AddressesSet.ipv6Address" {
                row["ipv6AddressesSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|a| text(a, "ipv6Address").to_owned())
                    .collect()
            } else if key == "association.publicDnsName" {
                vec![text(&row["association"], "publicDnsName").to_owned()]
            } else if key == "instanceState.name" {
                vec![text(&row["instanceState"], "name").to_owned()]
            } else if key == "monitoring.state" {
                vec![text(&row["monitoring"], "state").to_owned()]
            } else if matches!(key, "groupId" | "groupName") && row.get("groupSet").is_some() {
                row["groupSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|group| text(group, key).to_owned())
                    .collect()
            } else if key.starts_with("association.") || key.starts_with("attachment.") {
                let (collection, field) = match key {
                    "association.network-acl-association-id" => {
                        ("associationSet", "networkAclAssociationId")
                    }
                    "association.network-acl-id" => ("associationSet", "networkAclId"),
                    "association.main" => ("associationSet", "main"),
                    "association.subnet-id" => ("associationSet", "subnetId"),
                    "association.route-table-association-id" => {
                        ("associationSet", "routeTableAssociationId")
                    }
                    "attachment.vpc-id" => ("attachmentSet", "vpcId"),
                    "attachment.instance-id" => ("attachmentSet", "instanceId"),
                    "attachment.device" => ("attachmentSet", "device"),
                    "attachment.status" => ("attachmentSet", "status"),
                    _ => ("attachmentSet", "state"),
                };
                row[collection]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|a| a.get(field))
                    .map(|value| {
                        value
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| value.to_string())
                    })
                    .collect()
            } else {
                vec![
                    row[key]
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| row[key].to_string()),
                ]
            };
            candidates
                .iter()
                .any(|v| patterns.iter().any(|p| p.matches(v)))
        });
    }
    Ok(rows)
}
fn permission(rule: &Value) -> Value {
    let mut result = json!({"ipProtocol":rule["ipProtocol"],"ipRanges":[],"ipv6Ranges":[],"groups":[],"prefixListIds":[]});
    for key in ["fromPort", "toPort"] {
        if let Some(value) = rule.get(key) {
            result[key] = value.clone();
        }
    }
    for (field, collection, key) in [
        ("cidrIpv4", "ipRanges", "cidrIp"),
        ("cidrIpv6", "ipv6Ranges", "cidrIpv6"),
        ("prefixListId", "prefixListIds", "prefixListId"),
    ] {
        if let Some(value) = rule.get(field) {
            let mut range = json!({key:value});
            if let Some(description) = rule.get("description") {
                range["description"] = description.clone();
            }
            result[collection] = json!([range]);
        }
    }
    if let Some(group) = rule.get("referencedGroupInfo") {
        let mut group = group.clone();
        if let Some(description) = rule.get("description") {
            group["description"] = description.clone();
        }
        result["groups"] = json!([group]);
    }
    result
}
fn same_rule(left: &Value, right: &Value) -> bool {
    [
        "groupId",
        "isEgress",
        "ipProtocol",
        "fromPort",
        "toPort",
        "cidrIpv4",
        "cidrIpv6",
        "prefixListId",
    ]
    .iter()
    .all(|k| left[k] == right[k])
        && left["referencedGroupInfo"]["groupId"] == right["referencedGroupInfo"]["groupId"]
        && left["referencedGroupInfo"]["userId"] == right["referencedGroupInfo"]["userId"]
}
fn rule_requests(input: &Value) -> Result<Vec<Value>, Error> {
    let mut permissions = indexed(input, "IpPermissions");
    if !permissions.is_empty()
        && ["IpProtocol", "FromPort", "ToPort", "CidrIp"]
            .iter()
            .any(|key| input.get(*key).is_some())
    {
        return Err(invalid("Specify IpPermissions or a flat rule, not both"));
    }
    if permissions.is_empty() && input.get("IpProtocol").is_some() {
        let mut permission = input.clone();
        permission["IpRanges.1.CidrIp"] = json!(required(input, "CidrIp")?);
        permissions.push(permission);
    }
    let mut rules = vec![];
    for permission in permissions {
        let mut ports = json!({"ipProtocol":required(&permission, "IpProtocol")?});
        for (field, key) in [("FromPort", "fromPort"), ("ToPort", "toPort")] {
            if let Some(value) = permission.get(field) {
                ports[key] = json!(
                    value
                        .as_str()
                        .and_then(|v| v.parse::<i64>().ok())
                        .ok_or_else(|| invalid("Invalid port"))?
                );
            }
        }
        let before = rules.len();
        for (prefix, field, key) in [
            ("IpRanges", "CidrIp", "cidrIpv4"),
            ("Ipv6Ranges", "CidrIpv6", "cidrIpv6"),
            ("Groups", "GroupId", "referencedGroupInfo"),
            ("PrefixListIds", "PrefixListId", "prefixListId"),
        ] {
            for target in indexed(&permission, prefix) {
                let value = required(&target, field)?;
                let mut rule = ports.clone();
                rule[key] = if key == "referencedGroupInfo" {
                    let mut reference = json!({"groupId":value});
                    if let Some(owner) = target.get("UserId") {
                        reference["userId"] = owner.clone();
                    }
                    reference
                } else {
                    json!(value)
                };
                if let Some(description) = target.get("Description") {
                    rule["description"] = description.clone();
                }
                validate_rule(&mut rule)?;
                rules.push(rule);
            }
        }
        if rules.len() == before {
            return Err(invalid("Each permission must specify a target"));
        }
    }
    if rules.is_empty() {
        return Err(invalid("At least one IP permission is required"));
    }
    Ok(rules)
}

fn validate_rule_description(rule: &Value) -> Result<(), Error> {
    if let Some(value) = rule.get("description") {
        let description = value
            .as_str()
            .ok_or_else(|| invalid("Invalid rule description"))?;
        let address_range = rule.get("cidrIpv4").is_some() || rule.get("cidrIpv6").is_some();
        if description.len() > 255
            || !description.bytes().all(|byte| {
                byte.is_ascii_alphanumeric()
                    || b" ._-:/()#,@[]+=;{}!$*".contains(&byte)
                    || (address_range && byte == b'&')
            })
        {
            return Err(invalid("Invalid security group rule description"));
        }
    }
    Ok(())
}

fn validate_rule(rule: &mut Value) -> Result<(), Error> {
    validate_rule_description(rule)?;
    let protocol = security_group_protocol(required(rule, "ipProtocol")?)
        .ok_or_else(|| invalid("Invalid IP protocol"))?;
    for (field, ipv4) in [("cidrIpv4", true), ("cidrIpv6", false)] {
        if let Some(value) = rule.get(field) {
            let range = value
                .as_str()
                .and_then(|v| v.parse::<ipnet::IpNet>().ok())
                .filter(|range| matches!(range, ipnet::IpNet::V4(_)) == ipv4)
                .ok_or_else(|| invalid("Invalid security group CIDR"))?;
            rule[field] = json!(range.trunc().to_string());
        }
    }
    normalize_security_group_rule(rule);
    if matches!(protocol, 6 | 17 | 1 | 58) {
        let (Some(from), Some(to)) = (rule["fromPort"].as_i64(), rule["toPort"].as_i64()) else {
            return Err(invalid("Both FromPort and ToPort are required"));
        };
        let valid = if matches!(protocol, 6 | 17) {
            0 <= from && from <= to && to <= 65535
        } else {
            (-1..=255).contains(&from) && (-1..=255).contains(&to) && (from != -1 || to == -1)
        };
        if !valid {
            return Err(invalid("Invalid port range or ICMP type/code"));
        }
    }
    Ok(())
}

pub fn respond(action: &str, request_id: &str, result: Result<Value, Error>) -> Response {
    let (status, body) = match result {
        Ok(value) => {
            let mut body = format!(
                "<{action}Response xmlns=\"http://ec2.amazonaws.com/doc/2016-11-15/\"><requestId>{request_id}</requestId>"
            );
            if let Some(object) = value.as_object() {
                for (name, value) in object {
                    xml(&mut body, name, value);
                }
            }
            body.push_str(&format!("</{action}Response>"));
            (StatusCode::OK, body)
        }
        Err(error) => (
            error.status,
            format!(
                "<Response><Errors><Error><Code>{}</Code><Message>{}</Message></Error></Errors><RequestID>{request_id}</RequestID></Response>",
                quick_xml::escape::escape(&error.code),
                quick_xml::escape::escape(&error.message)
            ),
        ),
    };
    (
        status,
        [
            ("content-type", "text/xml"),
            ("x-amzn-requestid", request_id),
        ],
        body,
    )
        .into_response()
}
fn xml(output: &mut String, name: &str, value: &Value) {
    if value.is_null() {
        return;
    }
    output.push_str(&format!("<{name}>"));
    match value {
        Value::Array(items) => {
            for item in items {
                // Launch-template network groups use GroupIdStringList; other
                // groupSet shapes contain structures under item.
                let element = if name == "groupSet" && item.is_string() {
                    "groupId"
                } else {
                    "item"
                };
                xml(output, element, item);
            }
        }
        Value::Object(fields) => {
            for (name, value) in fields {
                xml(output, name, value);
            }
        }
        Value::String(value) => output.push_str(&quick_xml::escape::escape(value)),
        _ => output.push_str(&value.to_string()),
    }
    output.push_str(&format!("</{name}>"));
}

fn create_vpc(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    is_default: bool,
) -> Result<Value, Error> {
    let assign_ipv6 = ipv6::requested(input)?;
    let id = new_id("vpc");
    let network = ipam::vpc(db,ctx,input,&id)?;
    let vpc = json!({"vpcId":id,"state":"available","cidrBlock":network.to_string(),"isDefault":is_default,"instanceTenancy":input["InstanceTenancy"].as_str().unwrap_or("default"),"dhcpOptionsId":dhcp::initialize(db,ctx)?,"ownerId":ctx.account,"cidrBlockAssociationSet":[{"associationId":new_id("vpc-cidr-assoc"),"cidrBlock":network.to_string(),"cidrBlockState":{"state":"associated"}}],"tagSet":tags(input,"vpc")?});
    save(db, ctx, "vpc", &id, &vpc)?;
    db.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND id=?4",params![json!({"enableDnsSupport":true,"enableDnsHostnames":is_default,"enableNetworkAddressUsageMetrics":false}).to_string(),ctx.account,ctx.region,id])?;
    let group = create_group(
        db,
        ctx,
        "default",
        "default VPC security group",
        &id,
        json!([]),
    )?;
    let ingress = json!({"securityGroupRuleId":new_id("sgr"),"groupId":group,"groupOwnerId":ctx.account,"isEgress":false,"ipProtocol":"-1","referencedGroupInfo":{"groupId":group,"userId":ctx.account}});
    save(
        db,
        ctx,
        "security-group-rule",
        text(&ingress, "securityGroupRuleId"),
        &ingress,
    )?;
    let table_id = new_id("rtb");
    save(
        db,
        ctx,
        "route-table",
        &table_id,
        &json!({"routeTableId":table_id,"vpcId":id,"ownerId":ctx.account,"routeSet":[{"destinationCidrBlock":network.to_string(),"gatewayId":"local","state":"active","origin":"CreateRouteTable"}],"associationSet":[{"routeTableAssociationId":new_id("rtbassoc"),"routeTableId":table_id,"main":true,"associationState":{"state":"associated"}}],"tagSet":[]}),
    )?;
    let acl_id = new_id("acl");
    save(
        db,
        ctx,
        "network-acl",
        &acl_id,
        &json!({"networkAclId":acl_id,"vpcId":id,"ownerId":ctx.account,"isDefault":true,"associationSet":[],"entrySet":[{"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":false,"cidrBlock":"0.0.0.0/0"},{"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":true,"cidrBlock":"0.0.0.0/0"}],"tagSet":[]}),
    )?;
    if assign_ipv6 {
        ipv6::associate_vpc(db, ctx, &id, input)?;
        return load(db, ctx, "vpc", &id);
    }
    Ok(vpc)
}

fn create_subnet(
    db: &Connection,
    ctx: &Context,
    input: &Value,
    is_default: bool,
) -> Result<Value, Error> {
    let vpc_id = required(input, "VpcId")?;
    let vpc = load(db, ctx, "vpc", vpc_id)?;
    let range = cidr(required(input, "CidrBlock")?)?;
    let vpc_range = cidr(text(&vpc, "cidrBlock"))?;
    if !vpc_range.contains(&range) {
        return Err(Error::new(
            "InvalidSubnet.Range",
            "Subnet CIDR is outside the VPC",
        ));
    }
    for existing in list(db, ctx, "subnet")? {
        let other = cidr(text(&existing, "cidrBlock"))?;
        if text(&existing, "vpcId") == vpc_id
            && (range.contains(&other.network()) || other.contains(&range.network()))
        {
            return Err(Error::new(
                "InvalidSubnet.Conflict",
                "Subnet CIDR overlaps an existing subnet",
            ));
        }
    }
    let zones = (b'a'..=b'f')
        .map(|letter| format!("{}{}", ctx.region, letter as char))
        .collect::<Vec<_>>();
    let zone = if let Some(id) = input["AvailabilityZoneId"].as_str() {
        zones
            .iter()
            .find(|zone| zone_id(zone) == id)
            .cloned()
            .ok_or_else(|| invalid("Unknown availability zone ID"))?
    } else {
        input["AvailabilityZone"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| zones[0].clone())
    };
    if !zones.contains(&zone)
        || input["AvailabilityZone"]
            .as_str()
            .is_some_and(|name| name != zone)
    {
        return Err(invalid(
            "Availability zone is invalid or conflicts with its zone ID",
        ));
    }
    let id = new_id("subnet");
    let mut subnet = json!({"subnetId":id,"subnetArn":format!("arn:{}:ec2:{}:{}:subnet/{}",ctx.partition(),ctx.region,ctx.account,id),"vpcId":vpc_id,"state":"available","cidrBlock":range.to_string(),"availableIpAddressCount":(1u64<<(32-range.prefix_len()))-5,"availabilityZone":zone,"availabilityZoneId":zone_id(&zone),"ownerId":ctx.account,"defaultForAz":is_default,"mapPublicIpOnLaunch":is_default,"assignIpv6AddressOnCreation":false,"ipv6Native":false,"enableDns64":false,"tagSet":tags(input,"subnet")?,"privateDnsNameOptionsOnLaunch":{"hostnameType":"ip-name","enableResourceNameDnsARecord":false,"enableResourceNameDnsAAAARecord":false}});
    if let Some(arn) = input.get("OutpostArn") {
        if !arn.as_str().is_some_and(|arn| ctx.owns_outpost_arn(arn)) {
            return Err(invalid("Invalid subnet OutpostArn for this account and region"));
        }
        subnet["outpostArn"] = arn.clone();
    }
    if input["Ipv6Native"]
        .as_str()
        .map(boolean)
        .transpose()?
        .unwrap_or(false)
    {
        return Err(Error::unsupported("IPv6-only subnets"));
    }
    if let Some(range) = input["Ipv6CidrBlock"].as_str() {
        ipv6::associate_subnet(db, ctx, &mut subnet, range)?;
    }
    save(db, ctx, "subnet", &id, &subnet)?;
    for mut acl in list(db, ctx, "network-acl")? {
        if text(&acl, "vpcId") == vpc_id && acl["isDefault"] == true {
            let acl_id = text(&acl, "networkAclId").to_owned();
            acl["associationSet"].as_array_mut().ok_or_else(|| Error::internal("Invalid network ACL state"))?.push(json!({"networkAclAssociationId":new_id("aclassoc"),"networkAclId":acl_id,"subnetId":id}));
            save(db, ctx, "network-acl", &acl_id, &acl)?;
        }
    }
    Ok(subnet)
}

fn validate_interface_capacity(
    interface: &Value,
    kind: &aws_mock::ec2_catalog::types::InstanceType,
) -> Result<(), Error> {
    for (addresses, prefixes, code) in [
        ("privateIpAddressesSet", "ipv4PrefixSet", "PrivateIpAddressLimitExceeded"),
        ("ipv6AddressesSet", "ipv6PrefixSet", "Ipv6AddressLimitExceeded"),
    ] {
        let delegated = interface[prefixes].as_array().map_or(0, Vec::len);
        if delegated > 0 && !kind.supports_prefix_delegation() {
            return Err(invalid("Prefix delegation requires a Nitro instance type"));
        }
        if interface[addresses].as_array().map_or(0, Vec::len) + delegated > kind.ipv4 as usize {
            return Err(Error::new(code, "Interface exceeds this instance type's address limit"));
        }
    }
    Ok(())
}

fn private_addresses(
    tx: &Connection,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    reject_unsupported_interface_fields(input)?;
    let id = required(input, "NetworkInterfaceId")?;
    let mut interface = load(tx, ctx, "network-interface", id)?;
    if interface["requesterManaged"] == true {
        return Err(Error::new(
            "OperationNotPermitted",
            "The network interface is managed by its requesting service",
        ));
    }
    let subnet_id = text(&interface, "subnetId").to_owned();
    let requested = values(input, "PrivateIpAddress");
    let mut prefixes = values(input, "Ipv4Prefix")
        .into_iter()
        .map(|value| {
            value.parse::<Ipv4Net>().ok().filter(|net| net.prefix_len() == 28)
                .map(|net| net.trunc().to_string())
                .ok_or_else(|| invalid("Expected an IPv4 /28 prefix"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let prefix_count = aws_mock::ec2_catalog::ipv4_prefix_count(input, !prefixes.is_empty())?;
    let delegated = !prefixes.is_empty() || prefix_count > 0;
    let assigning = action == "AssignPrivateIpAddresses";
    prefixes.sort();
    prefixes.dedup();
    let mut held = interface["ipv4PrefixSet"].as_array().cloned().unwrap_or_default();
    let result = if assigning {
        let subnet = load(tx, ctx, "subnet", &subnet_id)?;
        let count = input["SecondaryPrivateIpAddressCount"]
            .as_str()
            .unwrap_or("0")
            .parse::<usize>()
            .map_err(|_| invalid("Invalid secondary address count"))?;
        if (!delegated && requested.is_empty() && count == 0) || (!requested.is_empty() && count != 0) {
            return Err(invalid("Specify addresses or a secondary address count"));
        }
        let allow_reassignment = boolean(input["AllowReassignment"].as_str().unwrap_or("false"))?;
        let mut seen = std::collections::HashSet::new();
        if requested.iter().any(|ip| !seen.insert(ip)) {
            return Err(Error::new(
                "InvalidIPAddress.InUse",
                "Duplicate private IP address",
            ));
        }
        let mut moved = BTreeMap::new();
        let new_addresses: Vec<_> = requested
            .iter()
            .filter(|ip| {
                !interface["privateIpAddressesSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|address| address["privateIpAddress"] == **ip)
            })
            .cloned()
            .collect();
        if allow_reassignment && !new_addresses.is_empty() {
            for mut owner in list(tx, ctx, "network-interface")? {
                if owner["subnetId"] != subnet_id || owner["networkInterfaceId"] == id {
                    continue;
                }
                let moving: Vec<_> = owner["privateIpAddressesSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|address| {
                        new_addresses
                            .iter()
                            .any(|ip| address["privateIpAddress"] == *ip)
                    })
                    .collect();
                if moving.is_empty() {
                    continue;
                }
                if moving.iter().any(|address| address["primary"] == true) {
                    return Err(Error::new(
                        "InvalidIPAddress.InUse",
                        "Cannot reassign a primary private IP address",
                    ));
                }
                let has_binding = moving.iter().any(|ip| ip["association"].is_object());
                for address in &moving {
                    moved.insert(
                        text(address, "privateIpAddress").to_owned(),
                        (*address).clone(),
                    );
                }
                let owner_id = text(&owner, "networkInterfaceId").to_owned();
                let eks_managed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM ec2_resources WHERE account=?1 AND region=?2 AND kind='network-interface' AND id=?3 AND json_extract(attributes,'$.runtime')='eks')",
                params![ctx.account, ctx.region, owner_id], |row| row.get(0))?;
                if owner["requesterManaged"] == true || eks_managed {
                    return Err(Error::new(
                        "OperationNotPermitted",
                        "The source network interface is managed by its requesting service",
                    ));
                }
                owner["privateIpAddressesSet"]
                    .as_array_mut()
                    .expect("interface addresses")
                    .retain(|address| {
                        !new_addresses
                            .iter()
                            .any(|ip| address["privateIpAddress"] == *ip)
                    });
                save(tx, ctx, "network-interface", &owner_id, &owner)?;
                if has_binding {
                    addresses::sync_interface(tx, ctx, &owner)?;
                }
            }
        }
        prefixes.retain(|p| !held.iter().any(|entry| entry["ipv4Prefix"] == *p));
        let blocks = aws_mock::ec2_catalog::allocate_ipv4_prefixes(
            tx, ctx, &subnet, &prefixes, prefix_count, &new_addresses,
        )?;
        let ips = allocate_ips_excluding_prefixes(tx, ctx, &subnet, &new_addresses, count, &blocks)?;
        let addresses = interface["privateIpAddressesSet"]
            .as_array_mut()
            .expect("interface addresses");
        for ip in &ips {
            addresses.push(moved.remove(ip).unwrap_or_else(|| json!({"privateIpAddress":ip,"privateDnsName":private_dns(ip,&ctx.region),"primary":false})));
        }
        let assigned = if requested.is_empty() {
            &ips
        } else {
            &requested
        };
        let mut result = json!({"networkInterfaceId":id});
        if !assigned.is_empty() {
            result["assignedPrivateIpAddressesSet"] = json!(assigned.iter()
                .map(|ip| json!({"privateIpAddress":ip})).collect::<Vec<_>>());
        }
        if delegated {
            let added = blocks.into_iter().map(|p| json!({"ipv4Prefix":p})).collect::<Vec<_>>();
            held.extend_from_slice(&added);
            result["assignedIpv4PrefixSet"] = json!(added);
        }
        if !held.is_empty() && addresses.len() + held.len() > 50 {
            return Err(Error::new("PrivateIpAddressLimitExceeded", "Too many IPv4 addresses and prefixes"));
        }
        result
    } else {
        if requested.is_empty() && !delegated {
            return Err(invalid("PrivateIpAddress or Ipv4Prefix is required"));
        }
        let addresses = interface["privateIpAddressesSet"]
            .as_array_mut()
            .expect("interface addresses");
        for ip in &requested {
            let address = addresses
                .iter()
                .find(|a| a["privateIpAddress"] == *ip)
                .ok_or_else(|| invalid("Address is not assigned to this interface"))?;
            if address["primary"] == true {
                return Err(invalid("Cannot unassign the primary address"));
            }
            if address["association"].is_object() {
                return Err(invalid(
                    "Disassociate the Elastic IP before unassigning its private address",
                ));
            }
        }
        addresses.retain(|a| !requested.iter().any(|ip| a["privateIpAddress"] == *ip));
        if prefixes.iter().any(|p| !held.iter().any(|entry| entry["ipv4Prefix"] == *p)) {
            return Err(invalid("Prefix is not assigned to this interface"));
        }
        held.retain(|entry| !prefixes.iter().any(|p| entry["ipv4Prefix"] == *p));
        json!({"return":true})
    };
    if delegated {
        if held.is_empty() {
            interface.as_object_mut().expect("interface").remove("ipv4PrefixSet");
        } else {
            interface["ipv4PrefixSet"] = json!(held);
        }
    }
    if assigning && let Some(owner) = interface["attachment"]["instanceId"].as_str() {
        let instance = load(tx, ctx, "instance", owner)?;
        if let Some(kind) = aws_mock::ec2_catalog::types::get(text(&instance, "instanceType")) {
            validate_interface_capacity(&interface, kind)?;
        }
    }
    save(tx, ctx, "network-interface", id, &interface)?;
    addresses::bind_instance(tx, ctx, &interface)?;
    if delegated || interface["privateIpAddressesSet"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|ip| ip["primary"] != true && ip["association"].is_object())
    {
        addresses::sync_interface(tx, ctx, &interface)?;
    }
    update_subnet_capacity(tx, ctx, &subnet_id)?;
    Ok(result)
}

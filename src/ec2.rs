pub(crate) mod instances;
mod keypairs;
mod metadata;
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
use ipnet::Ipv4Net;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub async fn handle(
    app: &std::sync::Arc<App>,
    ctx: &Context,
    action: &str,
    input: &Value,
) -> Result<Value, Error> {
    if keypairs::handles(action) {
        return keypairs::handle(app, ctx, action, input).await;
    }
    if instances::handles(action) {
        return instances::handle(app, ctx, action, input).await;
    }
    control(app, ctx, action, input)
}

fn control(app: &App, ctx: &Context, action: &str, input: &Value) -> Result<Value, Error> {
    let mut db = app.store.lock()?;
    let tx = db.transaction()?;
    let result = match action {
        action if templates::handles(action) => templates::control(&tx, ctx, action, input),
        "CreateVpc" => {
            let network = cidr(required(input, "CidrBlock")?)?;
            let id = new_id("vpc");
            let vpc = json!({"vpcId":id,"state":"available","cidrBlock":network.to_string(),"isDefault":false,"instanceTenancy":input["InstanceTenancy"].as_str().unwrap_or("default"),"dhcpOptionsId":"dopt-00000000000000001","ownerId":ctx.account,"cidrBlockAssociationSet":[{"associationId":new_id("vpc-cidr-assoc"),"cidrBlock":network.to_string(),"cidrBlockState":{"state":"associated"}}],"tagSet":tags(input,"vpc")?});
            save(&tx, ctx, "vpc", &id, &vpc)?;
            tx.execute("UPDATE ec2_resources SET attributes=?1 WHERE account=?2 AND region=?3 AND id=?4",params![json!({"enableDnsSupport":true,"enableDnsHostnames":false,"enableNetworkAddressUsageMetrics":false}).to_string(),ctx.account,ctx.region,id])?;
            let group = create_group(
                &tx,
                ctx,
                "default",
                "default VPC security group",
                &id,
                json!([]),
            )?;
            let ingress = json!({"securityGroupRuleId":new_id("sgr"),"groupId":group,"groupOwnerId":ctx.account,"isEgress":false,"ipProtocol":"-1","referencedGroupInfo":{"groupId":group,"userId":ctx.account}});
            save(
                &tx,
                ctx,
                "security-group-rule",
                text(&ingress, "securityGroupRuleId"),
                &ingress,
            )?;
            let table_id = new_id("rtb");
            save(
                &tx,
                ctx,
                "route-table",
                &table_id,
                &json!({"routeTableId":table_id,"vpcId":id,"ownerId":ctx.account,"routeSet":[{"destinationCidrBlock":network.to_string(),"gatewayId":"local","state":"active","origin":"CreateRouteTable"}],"associationSet":[{"routeTableAssociationId":new_id("rtbassoc"),"routeTableId":table_id,"main":true,"associationState":{"state":"associated"}}],"tagSet":[]}),
            )?;
            let acl_id = new_id("acl");
            save(
                &tx,
                ctx,
                "network-acl",
                &acl_id,
                &json!({"networkAclId":acl_id,"vpcId":id,"ownerId":ctx.account,"isDefault":true,"associationSet":[],"entrySet":[{"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":false,"cidrBlock":"0.0.0.0/0"},{"ruleNumber":100,"protocol":"-1","ruleAction":"allow","egress":true,"cidrBlock":"0.0.0.0/0"}],"tagSet":[]}),
            )?;
            Ok(json!({"vpc":vpc}))
        }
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
            if list(&tx, ctx, "internet-gateway")?.iter().any(|gateway| {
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
            remove(&tx, ctx, "vpc", vpc)?;
            Ok(json!({"return":true}))
        }
        "CreateSubnet" => {
            let vpc_id = required(input, "VpcId")?;
            let vpc = load(&tx, ctx, "vpc", vpc_id)?;
            let range = cidr(required(input, "CidrBlock")?)?;
            let vpc_range = cidr(text(&vpc, "cidrBlock"))?;
            if !vpc_range.contains(&range) {
                return Err(Error::new(
                    "InvalidSubnet.Range",
                    "Subnet CIDR is outside the VPC",
                ));
            }
            for existing in list(&tx, ctx, "subnet")? {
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
            let subnet = json!({"subnetId":id,"subnetArn":format!("arn:{}:ec2:{}:{}:subnet/{}",ctx.partition(),ctx.region,ctx.account,id),"vpcId":vpc_id,"state":"available","cidrBlock":range.to_string(),"availableIpAddressCount":(1u64<<(32-range.prefix_len()))-5,"availabilityZone":zone,"availabilityZoneId":zone_id(&zone),"ownerId":ctx.account,"defaultForAz":false,"mapPublicIpOnLaunch":false,"assignIpv6AddressOnCreation":false,"ipv6Native":false,"enableDns64":false,"tagSet":tags(input,"subnet")?,"privateDnsNameOptionsOnLaunch":{"hostnameType":"ip-name","enableResourceNameDnsARecord":false,"enableResourceNameDnsAAAARecord":false}});
            save(&tx, ctx, "subnet", &id, &subnet)?;
            for mut acl in list(&tx, ctx, "network-acl")? {
                if text(&acl, "vpcId") == vpc_id && acl["isDefault"] == true {
                    let acl_id = text(&acl, "networkAclId").to_owned();
                    acl["associationSet"].as_array_mut().ok_or_else(|| Error::internal("Invalid network ACL state"))?.push(json!({"networkAclAssociationId":new_id("aclassoc"),"networkAclId":acl_id,"subnetId":id}));
                    save(&tx, ctx, "network-acl", &acl_id, &acl)?;
                }
            }
            Ok(json!({"subnet":subnet}))
        }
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
                    subnet[key] = json!(boolean(value.as_str().unwrap_or_default())?);
                }
            }
            save(&tx, ctx, "subnet", id, &subnet)?;
            Ok(json!({"return":true}))
        }
        "DeleteSubnet" => {
            let id = required(input, "SubnetId")?;
            load(&tx, ctx, "subnet", id)?;
            check_msk_dependency(&tx, ctx, "clientSubnets", id)?;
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
            remove(&tx, ctx, "subnet", id)?;
            Ok(json!({"return":true}))
        }
        "CreateSecurityGroup" => {
            let name = required(input, "GroupName")?;
            let description = required(input, "GroupDescription")?;
            let vpc = required(input, "VpcId")?;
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
            let mut groups = selected(&tx, ctx, "security-group", "GroupId", input)?;
            let rules = list(&tx, ctx, "security-group-rule")?;
            for group in &mut groups {
                for (key, egress) in [("ipPermissions", false), ("ipPermissionsEgress", true)] {
                    let permissions = rules
                        .iter()
                        .filter(|r| r["groupId"] == group["groupId"] && r["isEgress"] == egress)
                        .map(permission)
                        .collect::<Vec<_>>();
                    group[key] = json!(permissions);
                }
            }
            Ok(json!({"securityGroupInfo":groups}))
        }
        "DeleteSecurityGroup" => {
            let id = required(input, "GroupId")?;
            let group = load(&tx, ctx, "security-group", id)?;
            if text(&group, "groupName") == "default" {
                return Err(Error::new(
                    "CannotDelete",
                    "Default security groups cannot be deleted",
                ));
            }
            check_msk_dependency(&tx, ctx, "securityGroups", id)?;
            check_elbv2_dependency(&tx, ctx, "$.SecurityGroups", "$", id)?;
            check_rds_dependency(&tx, ctx, "$.VpcSecurityGroups", "VpcSecurityGroupId", id)?;
            check_elasticache_dependency(&tx, ctx, "$.SecurityGroups", "$.SecurityGroupId", id)?;
            if list(&tx, ctx, "network-interface")?.iter().any(|eni| {
                eni["groupSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|group| group["groupId"] == id)
            }) {
                return Err(Error::new(
                    "DependencyViolation",
                    "Security group is attached to a network interface",
                ));
            }
            delete_group(&tx, ctx, id)?;
            Ok(json!({"return":true}))
        }
        "AuthorizeSecurityGroupIngress" | "AuthorizeSecurityGroupEgress" => {
            let group = required(input, "GroupId")?;
            load(&tx, ctx, "security-group", group)?;
            let egress = action.ends_with("Egress");
            let mut created = vec![];
            for permission in indexed(input, "IpPermissions") {
                let protocol = required(&permission, "IpProtocol")?;
                for (range, field, out_field) in [
                    ("IpRanges", "CidrIp", "cidrIpv4"),
                    ("Ipv6Ranges", "CidrIpv6", "cidrIpv6"),
                    ("Groups", "GroupId", "referencedGroupInfo"),
                    ("PrefixListIds", "PrefixListId", "prefixListId"),
                ] {
                    for target in indexed(&permission, range) {
                        let value = required(&target, field)?;
                        let mut rule = json!({"securityGroupRuleId":new_id("sgr"),"groupId":group,"groupOwnerId":ctx.account,"isEgress":egress,"ipProtocol":protocol,"tagSet":tags(input,"security-group-rule")?});
                        if out_field == "referencedGroupInfo" {
                            let referenced = load(&tx, ctx, "security-group", value)?;
                            rule[out_field] = json!({"groupId":value,"userId":ctx.account,"vpcId":referenced["vpcId"]});
                        } else {
                            rule[out_field] = json!(value);
                        }
                        if protocol != "-1" {
                            for (source, dest) in [("FromPort", "fromPort"), ("ToPort", "toPort")] {
                                if let Some(v) = permission.get(source) {
                                    rule[dest] = json!(
                                        v.as_str()
                                            .unwrap_or_default()
                                            .parse::<i64>()
                                            .map_err(|_| invalid("Invalid port"))?
                                    );
                                }
                            }
                        }
                        if let Some(description) = target.get("Description") {
                            rule["description"] = description.clone();
                        }
                        if list(&tx, ctx, "security-group-rule")?
                            .iter()
                            .any(|r| same_rule(r, &rule))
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
                }
            }
            if created.is_empty() {
                return Err(invalid("At least one IP permission is required"));
            }
            Ok(json!({"return":true,"securityGroupRuleSet":created}))
        }
        "RevokeSecurityGroupIngress" | "RevokeSecurityGroupEgress" => {
            let group = required(input, "GroupId")?;
            load(&tx, ctx, "security-group", group)?;
            let egress = action.ends_with("Egress");
            let ids = values(input, "SecurityGroupRuleId");
            let permissions = indexed(input, "IpPermissions");
            let mut removed = 0;
            for rule in list(&tx, ctx, "security-group-rule")? {
                if text(&rule, "groupId") != group || rule["isEgress"] != egress {
                    continue;
                }
                if ids
                    .iter()
                    .any(|id| id == text(&rule, "securityGroupRuleId"))
                    || permissions.iter().any(|p| matches_permission(&rule, p))
                {
                    remove(
                        &tx,
                        ctx,
                        "security-group-rule",
                        text(&rule, "securityGroupRuleId"),
                    )?;
                    removed += 1;
                }
            }
            if removed == 0 {
                return Err(Error::new(
                    "InvalidPermission.NotFound",
                    "Security group rule not found",
                ));
            }
            Ok(json!({"return":true}))
        }
        "ModifySecurityGroupRules" => {
            let group = required(input, "GroupId")?;
            load(&tx, ctx, "security-group", group)?;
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
                for (field, key) in [
                    ("IpProtocol", "ipProtocol"),
                    ("Description", "description"),
                    ("CidrIpv4", "cidrIpv4"),
                    ("CidrIpv6", "cidrIpv6"),
                    ("PrefixListId", "prefixListId"),
                ] {
                    if let Some(value) = update.get(format!("SecurityGroupRule.{field}")) {
                        rule[key] = value.clone();
                    }
                }
                for (field, key) in [("FromPort", "fromPort"), ("ToPort", "toPort")] {
                    if let Some(value) = update.get(format!("SecurityGroupRule.{field}")) {
                        let port = value
                            .as_str()
                            .and_then(|v| v.parse::<i64>().ok())
                            .filter(|p| (-1..=65535).contains(p))
                            .ok_or_else(|| invalid("Invalid port"))?;
                        rule[key] = json!(port);
                    }
                }
                save(&tx, ctx, "security-group-rule", id, &rule)?;
            }
            Ok(json!({"return":true}))
        }
        "CreateNetworkInterface" => {
            Ok(json!({"networkInterface":create_interface(&tx, ctx, input)?}))
        }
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
            let mut changed = false;
            if let Some(description) = input.get("Description.Value") {
                interface["description"] = description.clone();
                changed = true;
            }
            if let Some(check) = input["SourceDestCheck.Value"].as_str() {
                interface["sourceDestCheck"] = json!(boolean(check)?);
                changed = true;
            }
            let groups = values(input, "SecurityGroupId");
            if !groups.is_empty() {
                interface["groupSet"] =
                    interface_groups(&tx, ctx, text(&interface, "vpcId"), groups)?;
                changed = true;
            }
            if !changed {
                return Err(invalid("No supported network interface attribute supplied"));
            }
            save(&tx, ctx, "network-interface", id, &interface)?;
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
            remove(&tx, ctx, "network-interface", id)?;
            update_subnet_capacity(&tx, ctx, text(&interface, "subnetId"))?;
            Ok(json!({"return":true}))
        }
        "AssignPrivateIpAddresses" | "UnassignPrivateIpAddresses" => {
            reject_unsupported_interface_fields(input)?;
            if input["AllowReassignment"] == "true" {
                return Err(Error::unsupported("AllowReassignment"));
            }
            let id = required(input, "NetworkInterfaceId")?;
            let mut interface = load(&tx, ctx, "network-interface", id)?;
            let subnet_id = text(&interface, "subnetId").to_owned();
            let requested = values(input, "PrivateIpAddress");
            let result = if action == "AssignPrivateIpAddresses" {
                let subnet = load(&tx, ctx, "subnet", &subnet_id)?;
                let count = input["SecondaryPrivateIpAddressCount"]
                    .as_str()
                    .unwrap_or("0")
                    .parse::<usize>()
                    .map_err(|_| invalid("Invalid secondary address count"))?;
                if (requested.is_empty() && count == 0) || (!requested.is_empty() && count != 0) {
                    return Err(invalid("Specify addresses or a secondary address count"));
                }
                let ips = allocate_ips(&tx, ctx, &subnet, &requested, count)?;
                let addresses = interface["privateIpAddressesSet"]
                    .as_array_mut()
                    .expect("interface addresses");
                for ip in &ips {
                    addresses.push(json!({"privateIpAddress":ip,"privateDnsName":private_dns(ip,&ctx.region),"primary":false}));
                }
                json!({"networkInterfaceId":id,"assignedPrivateIpAddressesSet":ips.iter().map(|ip| json!({"privateIpAddress":ip})).collect::<Vec<_>>()})
            } else {
                if requested.is_empty() {
                    return Err(invalid("PrivateIpAddress is required"));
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
                }
                addresses.retain(|a| !requested.iter().any(|ip| a["privateIpAddress"] == *ip));
                json!({"return":true})
            };
            save(&tx, ctx, "network-interface", id, &interface)?;
            update_subnet_capacity(&tx, ctx, &subnet_id)?;
            Ok(result)
        }
        "DescribeNetworkInterfaces" => Ok(
            json!({"networkInterfaceSet":selected(&tx,ctx,"network-interface","NetworkInterfaceId",input)?}),
        ),
        "DescribeSecurityGroupRules" => Ok(
            json!({"securityGroupRuleSet":selected(&tx,ctx,"security-group-rule","SecurityGroupRuleId",input)?}),
        ),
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
            let table = json!({"routeTableId":id,"vpcId":vpc_id,"ownerId":ctx.account,"routeSet":[{"destinationCidrBlock":vpc["cidrBlock"],"gatewayId":"local","state":"active","origin":"CreateRouteTable"}],"associationSet":[],"propagatingVgwSet":[],"tagSet":tags(input,"route-table")?});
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
            if input.get("DestinationIpv6CidrBlock").is_some()
                || input.get("DestinationPrefixListId").is_some()
            {
                return Err(Error::unsupported("IPv6 and prefix-list routes"));
            }
            let destination = required(input, "DestinationCidrBlock")?
                .parse::<Ipv4Net>()
                .map_err(|_| invalid("Invalid route destination CIDR"))?
                .trunc()
                .to_string();
            let existing = table["routeSet"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|r| r["destinationCidrBlock"] == destination);
            if existing.is_some_and(|r| r["origin"] == "CreateRouteTable") {
                return Err(invalid("Cannot change the VPC local route"));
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
                if supplied.len() != 1 {
                    return Err(invalid("Exactly one route target is required"));
                }
                let field = supplied[0];
                let target = required(input, field)?;
                let key = match field {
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
                Some(
                    json!({"destinationCidrBlock":destination,key:target,"state":"active","origin":"CreateRoute"}),
                )
            };
            let routes = table["routeSet"].as_array_mut().expect("table routes");
            routes.retain(|r| r["destinationCidrBlock"] != destination);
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
                    let active = if let Some(id) = route["networkInterfaceId"].as_str() {
                        load(&tx, ctx, "network-interface", id).is_ok()
                    } else if let Some(id) = route["gatewayId"].as_str().filter(|id| *id != "local")
                    {
                        load(&tx, ctx, "internet-gateway", id).is_ok_and(|g| {
                            g["attachmentSet"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .any(|a| a["vpcId"] == vpc)
                        })
                    } else {
                        true
                    };
                    route["state"] = json!(if active { "active" } else { "blackhole" });
                }
            }
            Ok(json!({"routeTableSet":tables}))
        }
        "DescribeNetworkAcls" => {
            Ok(json!({"networkAclSet":selected(&tx,ctx,"network-acl","NetworkAclId",input)?}))
        }
        "DescribeTags" => {
            let mut statement = tx.prepare("SELECT kind,id,document FROM ec2_resources WHERE account=?1 AND region=?2 ORDER BY id")?;
            let rows = statement
                .query_map(params![ctx.account, ctx.region], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut found = vec![];
            for (kind, id, document) in rows {
                let document: Value = serde_json::from_str(&document)?;
                for tag in document["tagSet"].as_array().into_iter().flatten() {
                    found.push(json!({"resourceId":id,"resourceType":kind,"key":tag["key"],"value":tag["value"]}));
                }
            }
            for filter in indexed(input, "Filter") {
                let key = match required(&filter, "Name")? {
                    "resource-id" => "resourceId",
                    "resource-type" => "resourceType",
                    "key" => "key",
                    "value" => "value",
                    _ => return Err(invalid("Unknown tag filter")),
                };
                let patterns = values(&filter, "Value")
                    .into_iter()
                    .map(|pattern| {
                        glob::Pattern::new(&pattern)
                            .map_err(|_| invalid("Invalid tag filter pattern"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                found.retain(|tag| {
                    patterns
                        .iter()
                        .any(|pattern| pattern.matches(text(tag, key)))
                });
            }
            Ok(json!({"tagSet":found}))
        }
        "CreateTags" | "DeleteTags" => {
            let resources = values(input, "ResourceId");
            let changes = indexed(input, "Tag");
            if resources.is_empty() {
                return Err(invalid("ResourceId is required"));
            }
            for id in resources {
                let kind = kind_for_id(&id)?;
                let mut resource = load(&tx, ctx, kind, &id)?;
                let mut tags = resource["tagSet"].as_array().cloned().unwrap_or_default();
                for change in &changes {
                    let key = required(change, "Key")?;
                    if key.to_ascii_lowercase().starts_with("aws:") {
                        return Err(invalid("The aws: tag prefix is reserved"));
                    }
                    if action == "CreateTags" {
                        tags.retain(|t| text(t, "key") != key);
                        tags.push(
                            json!({"key":key,"value":change["Value"].as_str().unwrap_or_default()}),
                        );
                    } else {
                        tags.retain(|t| {
                            text(t, "key") != key
                                || change.get("Value").is_some_and(|v| v != &t["value"])
                        });
                    }
                }
                resource["tagSet"] = json!(tags);
                if kind == "instance" {
                    metadata::validate_tags(&resource)?;
                }
                save(&tx, ctx, kind, &id, &resource)?;
            }
            Ok(json!({"return":true}))
        }
        "DescribeAvailabilityZones" => {
            let zones=(b'a'..=b'f').map(|letter| { let name=format!("{}{}",ctx.region,letter as char); json!({"zoneName":name,"zoneId":zone_id(&name),"zoneType":"availability-zone","regionName":ctx.region,"state":"available","optInStatus":"opt-in-not-required","groupName":ctx.region,"networkBorderGroup":ctx.region}) }).collect::<Vec<_>>();
            Ok(json!({"availabilityZoneInfo":zones}))
        }
        _ => Err(Error::unsupported(action)),
    }?;
    tx.commit()?;
    Ok(result)
}

fn create_interface(db: &Connection, ctx: &Context, input: &Value) -> Result<Value, Error> {
    reject_unsupported_interface_fields(input)?;
    let subnet_id = required(input, "SubnetId")?;
    let subnet = load(db, ctx, "subnet", subnet_id)?;
    let groups = interface_groups(
        db,
        ctx,
        text(&subnet, "vpcId"),
        values(input, "SecurityGroupId"),
    )?;
    let mut addresses = indexed(input, "PrivateIpAddresses");
    if let Some(primary) = input.get("PrivateIpAddress") {
        if !addresses.is_empty() {
            return Err(invalid(
                "Specify PrivateIpAddress or PrivateIpAddresses, not both",
            ));
        }
        addresses.push(json!({"PrivateIpAddress":primary,"Primary":"true"}));
    }
    let primary_count = addresses
        .iter()
        .filter(|a| text(a, "Primary") == "true")
        .count();
    if primary_count > 1 || (!addresses.is_empty() && primary_count != 1) {
        return Err(invalid("Exactly one address must be primary"));
    }
    let requested = addresses
        .iter()
        .map(|a| required(a, "PrivateIpAddress").map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    let secondary = input["SecondaryPrivateIpAddressCount"]
        .as_str()
        .unwrap_or("0")
        .parse::<usize>()
        .map_err(|_| invalid("Invalid secondary address count"))?;
    let ips = allocate_ips(
        db,
        ctx,
        &subnet,
        &requested,
        secondary
            .checked_add(usize::from(addresses.is_empty()))
            .ok_or_else(|| invalid("Invalid secondary address count"))?,
    )?;
    let primary = addresses
        .iter()
        .find(|a| text(a, "Primary") == "true")
        .map(|a| text(a, "PrivateIpAddress"))
        .unwrap_or(&ips[0]);
    let id = new_id("eni");
    let interface = json!({"networkInterfaceId":id,"subnetId":subnet_id,"vpcId":subnet["vpcId"],"availabilityZone":subnet["availabilityZone"],"ownerId":ctx.account,"requesterManaged":false,"status":"available","description":input["Description"].as_str().unwrap_or_default(),"interfaceType":"interface","macAddress":format!("02:00:{}:{}:{}:{}",&id[4..6],&id[6..8],&id[8..10],&id[10..12]),"privateIpAddress":primary,"privateDnsName":private_dns(primary,&ctx.region),"sourceDestCheck":true,"groupSet":groups,"privateIpAddressesSet":ips.iter().map(|ip| json!({"privateIpAddress":ip,"privateDnsName":private_dns(ip,&ctx.region),"primary":ip==primary})).collect::<Vec<_>>(),"ipv6AddressesSet":[],"tagSet":tags(input,"network-interface")?});
    save(db, ctx, "network-interface", &id, &interface)?;
    update_subnet_capacity(db, ctx, subnet_id)?;
    Ok(interface)
}

fn reject_unsupported_interface_fields(input: &Value) -> Result<(), Error> {
    for key in input.as_object().into_iter().flatten().map(|(key, _)| key) {
        if [
            "Ipv6",
            "Ipv4Prefix",
            "Attachment.",
            "AssociatePublicIpAddress",
            "AssociatedSubnetId",
            "EnaSrd",
            "ConnectionTracking",
            "Operator.",
            "EnablePrimaryIpv6",
        ]
        .iter()
        .any(|prefix| key.starts_with(prefix))
        {
            return Err(Error::unsupported(key));
        }
    }
    if input["InterfaceType"]
        .as_str()
        .is_some_and(|kind| kind != "interface")
    {
        return Err(Error::unsupported("Network interface type"));
    }
    Ok(())
}

fn private_dns(ip: &str, region: &str) -> String {
    format!(
        "ip-{}.{}",
        ip.replace('.', "-"),
        if region == "us-east-1" {
            "ec2.internal".into()
        } else {
            format!("{region}.compute.internal")
        }
    )
}

fn interface_groups(
    db: &Connection,
    ctx: &Context,
    vpc: &str,
    mut ids: Vec<String>,
) -> Result<Value, Error> {
    if ids.is_empty() {
        let default = list(db, ctx, "security-group")?
            .into_iter()
            .find(|g| g["vpcId"] == vpc && g["groupName"] == "default")
            .ok_or_else(|| Error::internal("VPC has no default security group"))?;
        ids.push(text(&default, "groupId").to_owned());
    }
    ids.sort();
    ids.dedup();
    let mut groups = vec![];
    for id in ids {
        let group = load(db, ctx, "security-group", &id)?;
        if group["vpcId"] != vpc {
            return Err(invalid(
                "Security group and interface must belong to the same VPC",
            ));
        }
        groups.push(json!({"groupId":id,"groupName":group["groupName"]}));
    }
    Ok(json!(groups))
}

fn allocate_ips(
    db: &Connection,
    ctx: &Context,
    subnet: &Value,
    requested: &[String],
    count: usize,
) -> Result<Vec<String>, Error> {
    let range = cidr(text(subnet, "cidrBlock"))?;
    let first = u32::from(range.network()) + 4;
    let last = u32::from(range.broadcast()) - 1;
    let mut used = std::collections::HashSet::new();
    for interface in list(db, ctx, "network-interface")? {
        if interface["subnetId"] == subnet["subnetId"] {
            for address in interface["privateIpAddressesSet"]
                .as_array()
                .into_iter()
                .flatten()
            {
                used.insert(
                    text(address, "privateIpAddress")
                        .parse::<std::net::Ipv4Addr>()
                        .map_err(|_| Error::internal("Invalid stored IP address"))?,
                );
            }
        }
    }
    let mut assigned = vec![];
    for ip in requested {
        let address = ip
            .parse::<std::net::Ipv4Addr>()
            .map_err(|_| invalid("Invalid IPv4 address"))?;
        if !(first..=last).contains(&u32::from(address)) {
            return Err(invalid("Address is reserved or outside the subnet"));
        }
        if !used.insert(address) {
            return Err(Error::new(
                "InvalidIPAddress.InUse",
                "Private IP address is already in use",
            ));
        }
        assigned.push(address.to_string());
    }
    if count > (last - first + 1) as usize - used.len() {
        return Err(Error::new(
            "InsufficientFreeAddressesInSubnet",
            "Subnet has too few available addresses",
        ));
    }
    let mut remaining = count;
    for number in first..=last {
        if remaining == 0 {
            break;
        }
        let address = std::net::Ipv4Addr::from(number);
        if used.insert(address) {
            assigned.push(address.to_string());
            remaining -= 1;
        }
    }
    Ok(assigned)
}

fn update_subnet_capacity(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    let mut subnet = load(db, ctx, "subnet", id)?;
    let range = cidr(text(&subnet, "cidrBlock"))?;
    let used: usize = list(db, ctx, "network-interface")?
        .iter()
        .filter(|eni| eni["subnetId"] == id)
        .map(|eni| eni["privateIpAddressesSet"].as_array().map_or(0, Vec::len))
        .sum();
    subnet["availableIpAddressCount"] =
        json!((1u64 << (32 - range.prefix_len())) - 5 - used as u64);
    save(db, ctx, "subnet", id, &subnet)
}

fn check_elbv2_dependency(
    db: &Connection,
    ctx: &Context,
    path: &str,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let table: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='elbv2_resources')",
        [],
        |r| r.get(0),
    )?;
    if !table {
        return Ok(());
    }
    let used: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM elbv2_resources, json_each(json_extract(document,?3)) WHERE account=?1 AND region=?2 AND kind='loadbalancer' AND CASE WHEN ?4='$' THEN json_each.value ELSE json_extract(json_each.value,?4) END = ?5)",params![ctx.account,ctx.region,path,field,id],|r|r.get(0))?;
    if used {
        return Err(Error::new(
            "DependencyViolation",
            "Resource is in use by a load balancer",
        ));
    }
    Ok(())
}

fn check_elasticache_dependency(
    db: &Connection,
    ctx: &Context,
    path: &str,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let table: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='elasticache_resources')",
        [],
        |r| r.get(0),
    )?;
    if !table {
        return Ok(());
    }
    let used: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM elasticache_resources, json_each(json_extract(document,?3)) WHERE account=?1 AND region=?2 AND kind='cluster' AND CASE WHEN ?4='$' THEN json_each.value ELSE json_extract(json_each.value,?4) END = ?5)",params![ctx.account,ctx.region,path,field,id],|r|r.get(0))?;
    if used {
        return Err(Error::new(
            "DependencyViolation",
            "Resource is in use by a cache cluster",
        ));
    }
    Ok(())
}

fn check_rds_dependency(
    db: &Connection,
    ctx: &Context,
    path: &str,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let catalog: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='rds_resources')",
        [],
        |r| r.get(0),
    )?;
    if !catalog {
        return Ok(());
    }
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM rds_resources, json_each(json_extract(document,?3)) WHERE account=?1 AND region=?2 AND kind='db' AND json_extract(json_each.value,?4)=?5)",params![ctx.account,ctx.region,path,format!("$.{field}"),id],|r|r.get(0))?;
    if exists {
        return Err(Error::new(
            "DependencyViolation",
            "An RDS instance uses this resource",
        ));
    }
    Ok(())
}

fn check_msk_dependency(
    db: &Connection,
    ctx: &Context,
    field: &str,
    id: &str,
) -> Result<(), Error> {
    let catalog: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='msk_clusters')",
        [],
        |row| row.get(0),
    )?;
    if !catalog {
        return Ok(());
    }
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM msk_clusters, json_each(json_extract(info, ?3)) WHERE account=?1 AND region=?2 AND json_each.value=?4)", params![ctx.account,ctx.region,format!("$.brokerNodeGroupInfo.{field}"),id], |row| row.get(0))?;
    if exists {
        return Err(Error::new(
            "DependencyViolation",
            "An MSK cluster uses this resource",
        ));
    }
    Ok(())
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or_default()
}
fn required<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    let value = text(input, name);
    if value.is_empty() {
        Err(Error::new(
            "MissingParameter",
            format!("{name} is required"),
        ))
    } else {
        Ok(value)
    }
}
fn invalid(message: &str) -> Error {
    Error::new("InvalidParameterValue", message)
}
fn boolean(value: &str) -> Result<bool, Error> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(invalid("Expected true or false")),
    }
}
fn new_id(prefix: &str) -> String {
    format!(
        "{}-{}",
        prefix,
        &uuid::Uuid::new_v4().simple().to_string()[..17]
    )
}
fn cidr(value: &str) -> Result<Ipv4Net, Error> {
    let range = value
        .parse::<Ipv4Net>()
        .map_err(|_| invalid("Invalid IPv4 CIDR block"))?
        .trunc();
    if !(16..=28).contains(&range.prefix_len()) {
        return Err(invalid("CIDR prefix length must be between 16 and 28"));
    }
    Ok(range)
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
fn values(input: &Value, prefix: &str) -> Vec<String> {
    input
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(k, _)| k.starts_with(&format!("{prefix}.")))
        .filter_map(|(_, v)| v.as_str().map(str::to_owned))
        .collect()
}
fn indexed(input: &Value, prefix: &str) -> Vec<Value> {
    let mut records: BTreeMap<usize, serde_json::Map<String, Value>> = BTreeMap::new();
    for (key, value) in input.as_object().into_iter().flatten() {
        if let Some((index, field)) = key
            .strip_prefix(&format!("{prefix}."))
            .and_then(|k| k.split_once('.'))
            && let Ok(index) = index.parse()
        {
            records
                .entry(index)
                .or_default()
                .insert(field.into(), value.clone());
        }
    }
    records.into_values().map(Value::Object).collect()
}
fn tags(input: &Value, kind: &str) -> Result<Value, Error> {
    let mut tags = vec![];
    for spec in indexed(input, "TagSpecification") {
        if text(&spec, "ResourceType") == kind {
            for tag in indexed(&spec, "Tag") {
                let key = required(&tag, "Key")?;
                if key.to_ascii_lowercase().starts_with("aws:") {
                    return Err(invalid("The aws: tag prefix is reserved"));
                }
                tags.push(json!({"key":key,"value":tag["Value"].as_str().unwrap_or_default()}));
            }
        }
    }
    Ok(json!(tags))
}
pub(crate) fn save(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id: &str,
    value: &Value,
) -> Result<(), Error> {
    db.execute("INSERT INTO ec2_resources(account,region,kind,id,document) VALUES (?1,?2,?3,?4,?5) ON CONFLICT(account,region,kind,id) DO UPDATE SET document=excluded.document",params![ctx.account,ctx.region,kind,id,value.to_string()])?;
    Ok(())
}
fn missing(kind: &str, id: &str) -> Error {
    let code = match kind {
        "vpc" => "InvalidVpcID.NotFound",
        "subnet" => "InvalidSubnetID.NotFound",
        "security-group" => "InvalidGroup.NotFound",
        "security-group-rule" => "InvalidSecurityGroupRuleId.NotFound",
        "route-table" => "InvalidRouteTableID.NotFound",
        "network-acl" => "InvalidNetworkAclID.NotFound",
        "network-interface" => "InvalidNetworkInterfaceID.NotFound",
        "internet-gateway" => "InvalidInternetGatewayID.NotFound",
        "instance" => "InvalidInstanceID.NotFound",
        "launch-template" => "InvalidLaunchTemplateId.NotFound",
        "volume" => "InvalidVolume.NotFound",
        "key-pair" => "InvalidKeyPair.NotFound",
        "iam-instance-profile-association" => "InvalidAssociationID.NotFound",
        _ => "InvalidID.NotFound",
    };
    Error::new(code, format!("The {kind} '{id}' does not exist"))
}
pub(crate) fn load(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<Value, Error> {
    let value: String=db.query_row("SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",params![ctx.account,ctx.region,kind,id],|r| r.get(0)).optional()?.ok_or_else(|| missing(kind,id))?;
    Ok(serde_json::from_str(&value)?)
}
pub(crate) fn list(db: &Connection, ctx: &Context, kind: &str) -> Result<Vec<Value>, Error> {
    let mut statement = db.prepare(
        "SELECT document FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 ORDER BY id",
    )?;
    let rows = statement
        .query_map(params![ctx.account, ctx.region, kind], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|v| serde_json::from_str(&v).map_err(Into::into))
        .collect()
}
fn remove(db: &Connection, ctx: &Context, kind: &str, id: &str) -> Result<(), Error> {
    db.execute(
        "DELETE FROM ec2_resources WHERE account=?1 AND region=?2 AND kind=?3 AND id=?4",
        params![ctx.account, ctx.region, kind, id],
    )?;
    Ok(())
}
fn selected(
    db: &Connection,
    ctx: &Context,
    kind: &str,
    id_prefix: &str,
    input: &Value,
) -> Result<Vec<Value>, Error> {
    let ids = values(input, id_prefix);
    let mut rows = if ids.is_empty() {
        list(db, ctx, kind)?
    } else {
        ids.iter()
            .map(|id| load(db, ctx, kind, id))
            .collect::<Result<Vec<_>, _>>()?
    };
    for filter in indexed(input, "Filter") {
        let name = required(&filter, "Name")?;
        let patterns = values(&filter, "Value")
            .into_iter()
            .map(|v| glob::Pattern::new(&v).map_err(|_| invalid("Invalid filter pattern")))
            .collect::<Result<Vec<_>, _>>()?;
        let key = match name {
            "vpc-id" => "vpcId",
            "subnet-id" => "subnetId",
            "network-interface-id" => "networkInterfaceId",
            "instance-id" => "instanceId",
            "instance-type" => "instanceType",
            "launch-template-id" => "launchTemplateId",
            "launch-template-name" => "launchTemplateName",
            "image-id" => "imageId",
            "key-name" => "keyName",
            "key-pair-id" if kind == "key-pair" => "keyPairId",
            "fingerprint" if kind == "key-pair" => "keyFingerprint",
            "key-type" if kind == "key-pair" => "keyType",
            "volume-id" => "volumeId",
            "volume-type" if kind == "volume" => "volumeType",
            "size" | "encrypted" if kind == "volume" => name,
            "snapshot-id" if kind == "volume" => "snapshotId",
            "attachment.instance-id" | "attachment.device" | "attachment.status"
                if kind == "volume" =>
            {
                name
            }
            "instance-state-name" => "instanceState.name",
            "private-ip-address" => "privateIpAddress",
            "status" => "status",
            "description" => "description",
            "interface-type" => "interfaceType",
            "group-id" => "groupId",
            "group-name" => "groupName",
            "cidr" | "cidr-block" => "cidrBlock",
            "availability-zone" => "availabilityZone",
            "availability-zone-id" => "availabilityZoneId",
            "is-default" | "default" => "isDefault",
            "state" => "state",
            "owner-id" => "ownerId",
            "route-table-id" => "routeTableId",
            "network-acl-id" => "networkAclId",
            "is-egress" => "isEgress",
            "security-group-rule-id" => "securityGroupRuleId",
            "association.main"
            | "association.subnet-id"
            | "association.route-table-association-id"
            | "attachment.vpc-id"
            | "attachment.state" => name,
            "internet-gateway-id" => "internetGatewayId",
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
            let candidates: Vec<String> = if let Some(tag) = key.strip_prefix("tag:") {
                row["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|t| text(t, "key") == tag)
                    .map(|t| text(t, "value").into())
                    .collect()
            } else if key == "tag-key" {
                row["tagSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|t| text(t, "key").into())
                    .collect()
            } else if key == "instanceState.name" {
                vec![text(&row["instanceState"], "name").to_owned()]
            } else if key == "groupId" && row.get("groupSet").is_some() {
                row["groupSet"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|group| text(group, "groupId").to_owned())
                    .collect()
            } else if key.starts_with("association.") || key.starts_with("attachment.") {
                let (collection, field) = match key {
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
fn create_group(
    db: &Connection,
    ctx: &Context,
    name: &str,
    description: &str,
    vpc: &str,
    tags: Value,
) -> Result<String, Error> {
    let id = new_id("sg");
    save(
        db,
        ctx,
        "security-group",
        &id,
        &json!({"groupId":id,"groupName":name,"groupDescription":description,"vpcId":vpc,"ownerId":ctx.account,"tagSet":tags}),
    )?;
    let rule = json!({"securityGroupRuleId":new_id("sgr"),"groupId":id,"groupOwnerId":ctx.account,"isEgress":true,"ipProtocol":"-1","cidrIpv4":"0.0.0.0/0","tagSet":[]});
    save(
        db,
        ctx,
        "security-group-rule",
        text(&rule, "securityGroupRuleId"),
        &rule,
    )?;
    Ok(id)
}
fn delete_group(db: &Connection, ctx: &Context, id: &str) -> Result<(), Error> {
    for rule in list(db, ctx, "security-group-rule")? {
        if text(&rule, "groupId") != id && text(&rule["referencedGroupInfo"], "groupId") == id {
            return Err(Error::new(
                "DependencyViolation",
                "Another security group references this group",
            ));
        }
    }
    for rule in list(db, ctx, "security-group-rule")? {
        if text(&rule, "groupId") == id {
            remove(
                db,
                ctx,
                "security-group-rule",
                text(&rule, "securityGroupRuleId"),
            )?;
        }
    }
    remove(db, ctx, "security-group", id)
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
}
fn matches_permission(rule: &Value, permission: &Value) -> bool {
    if text(rule, "ipProtocol") != text(permission, "IpProtocol") {
        return false;
    }
    for (field, key) in [("FromPort", "fromPort"), ("ToPort", "toPort")] {
        if text(rule, "ipProtocol") != "-1"
            && let Some(port) = permission.get(field)
            && port.as_str().and_then(|v| v.parse::<i64>().ok()) != rule[key].as_i64()
        {
            return false;
        }
    }
    for (prefix, key, stored) in [
        ("IpRanges", "CidrIp", "cidrIpv4"),
        ("Ipv6Ranges", "CidrIpv6", "cidrIpv6"),
        ("PrefixListIds", "PrefixListId", "prefixListId"),
    ] {
        if indexed(permission, prefix)
            .iter()
            .any(|p| p[key] == rule[stored])
        {
            return true;
        }
    }
    indexed(permission, "Groups")
        .iter()
        .any(|p| p["GroupId"] == rule["referencedGroupInfo"]["groupId"])
}
fn kind_for_id(id: &str) -> Result<&'static str, Error> {
    for (prefix, kind) in [
        ("vpc-", "vpc"),
        ("subnet-", "subnet"),
        ("sg-", "security-group"),
        ("sgr-", "security-group-rule"),
        ("rtb-", "route-table"),
        ("acl-", "network-acl"),
        ("eni-", "network-interface"),
        ("igw-", "internet-gateway"),
        ("i-", "instance"),
        ("vol-", "volume"),
        ("lt-", "launch-template"),
        ("key-", "key-pair"),
    ] {
        if id.starts_with(prefix) {
            return Ok(kind);
        }
    }
    Err(invalid("Unsupported resource ID"))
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

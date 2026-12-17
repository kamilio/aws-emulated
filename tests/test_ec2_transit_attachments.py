import sqlite3

from test_ec2_acls import client, failure


def network(api, cidr='10.80.0.0/16'):
    vpc = api.create_vpc(CidrBlock=cidr)['Vpc']['VpcId']
    prefix = '.'.join(cidr.split('.')[:2])
    subnets = [api.create_subnet(VpcId=vpc, CidrBlock=f'{prefix}.{index}.0/24', AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId']
               for index, zone in enumerate(['a', 'b', 'c'])]
    return vpc, subnets


def attach(api, gateway, vpc, subnets, **kwargs):
    return api.create_transit_gateway_vpc_attachment(TransitGatewayId=gateway, VpcId=vpc, SubnetIds=subnets, **kwargs)['TransitGatewayVpcAttachment']


def test_vpc_attachment_defaults_modify_tags_restart_and_dependencies(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    gateway = api.create_transit_gateway()['TransitGateway']
    gid = gateway['TransitGatewayId']
    table = gateway['Options']['AssociationDefaultRouteTableId']
    vpc, subnets = network(api)
    attachment = attach(api, gid, vpc, subnets[:2], TagSpecifications=[{'ResourceType': 'transit-gateway-attachment', 'Tags': [{'Key': 'Name', 'Value': 'native'}]}])
    aid = attachment['TransitGatewayAttachmentId']
    assert attachment['State'] == 'available' and attachment['VpcOwnerId'] == '123456789012'
    assert attachment['SubnetIds'] == subnets[:2]
    assert attachment['Options']['DnsSupport'] == 'enable'
    assert attachment['Options']['Ipv6Support'] == 'disable'
    generic = api.describe_transit_gateway_attachments(TransitGatewayAttachmentIds=[aid])['TransitGatewayAttachments'][0]
    assert generic['ResourceType'] == 'vpc' and generic['ResourceId'] == vpc
    assert generic['Association'] == {'TransitGatewayRouteTableId': table, 'State': 'associated'}
    assert api.get_transit_gateway_route_table_propagations(TransitGatewayRouteTableId=table)['TransitGatewayRouteTablePropagations'][0]['TransitGatewayAttachmentId'] == aid
    failure('DependencyViolation', api.delete_transit_gateway, TransitGatewayId=gid)
    failure('DependencyViolation', api.delete_vpc, VpcId=vpc)
    failure('DependencyViolation', api.delete_subnet, SubnetId=subnets[0])
    updated = api.modify_transit_gateway_vpc_attachment(TransitGatewayAttachmentId=aid, RemoveSubnetIds=[subnets[0]], AddSubnetIds=[subnets[2]], Options={'DnsSupport': 'disable', 'ApplianceModeSupport': 'enable'})['TransitGatewayVpcAttachment']
    assert set(updated['SubnetIds']) == set(subnets[1:])
    assert updated['Options']['DnsSupport'] == 'disable' and updated['Options']['ApplianceModeSupport'] == 'enable'
    api.create_tags(Resources=[aid], Tags=[{'Key': 'Name', 'Value': 'changed'}])
    assert api.describe_transit_gateway_vpc_attachments(Filters=[{'Name': 'tag:Name', 'Values': ['changed']}])['TransitGatewayVpcAttachments'][0]['TransitGatewayAttachmentId'] == aid
    process.terminate(); process.wait(timeout=15); emulator()
    assert api.describe_transit_gateway_attachments(TransitGatewayAttachmentIds=[aid])['TransitGatewayAttachments'][0]['Association'] == generic['Association']
    assert set(api.describe_transit_gateway_vpc_attachments()['TransitGatewayVpcAttachments'][0]['SubnetIds']) == set(subnets[1:])
    assert api.delete_transit_gateway_vpc_attachment(TransitGatewayAttachmentId=aid)['TransitGatewayVpcAttachment']['State'] == 'deleted'
    assert api.get_transit_gateway_route_table_associations(TransitGatewayRouteTableId=table)['Associations'] == []
    assert api.get_transit_gateway_route_table_propagations(TransitGatewayRouteTableId=table)['TransitGatewayRouteTablePropagations'] == []
    api.delete_transit_gateway(TransitGatewayId=gid)
    for subnet in subnets:
        api.delete_subnet(SubnetId=subnet)
    api.delete_vpc(VpcId=vpc)


def test_vpc_attachment_table_membership_defaults_do_not_move_existing_attachments(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    gateway = api.create_transit_gateway()['TransitGateway']
    gid = gateway['TransitGatewayId']
    old = gateway['Options']['AssociationDefaultRouteTableId']
    vpc, subnets = network(api)
    aid = attach(api, gid, vpc, subnets[:1])['TransitGatewayAttachmentId']
    new = api.create_transit_gateway_route_table(TransitGatewayId=gid)['TransitGatewayRouteTable']['TransitGatewayRouteTableId']
    api.modify_transit_gateway(TransitGatewayId=gid, Options={'AssociationDefaultRouteTableId': new, 'PropagationDefaultRouteTableId': new})
    assert api.get_transit_gateway_route_table_associations(TransitGatewayRouteTableId=old)['Associations'][0]['TransitGatewayAttachmentId'] == aid
    failure('DependencyViolation', api.delete_transit_gateway_route_table, TransitGatewayRouteTableId=old)
    failure('Resource.AlreadyAssociated', api.associate_transit_gateway_route_table, TransitGatewayRouteTableId=new, TransitGatewayAttachmentId=aid)
    assert api.disassociate_transit_gateway_route_table(TransitGatewayRouteTableId=old, TransitGatewayAttachmentId=aid)['Association']['State'] == 'disassociated'
    assert api.associate_transit_gateway_route_table(TransitGatewayRouteTableId=new, TransitGatewayAttachmentId=aid)['Association']['State'] == 'associated'
    api.enable_transit_gateway_route_table_propagation(TransitGatewayRouteTableId=new, TransitGatewayAttachmentId=aid)
    reverse = api.get_transit_gateway_attachment_propagations(TransitGatewayAttachmentId=aid)['TransitGatewayAttachmentPropagations']
    assert {p['TransitGatewayRouteTableId'] for p in reverse} == {old, new}
    assert all(p['State'] == 'enabled' for p in reverse)
    assert api.get_transit_gateway_attachment_propagations(TransitGatewayAttachmentId=aid, Filters=[{'Name': 'transit-gateway-route-table-id', 'Values': [new]}])['TransitGatewayAttachmentPropagations'] == [{'TransitGatewayRouteTableId': new, 'State': 'enabled'}]
    assert len(api.get_transit_gateway_route_table_propagations(TransitGatewayRouteTableId=old)['TransitGatewayRouteTablePropagations']) == 1
    api.disable_transit_gateway_route_table_propagation(TransitGatewayRouteTableId=old, TransitGatewayAttachmentId=aid)
    api.delete_transit_gateway_route_table(TransitGatewayRouteTableId=old)
    assert api.describe_transit_gateway_attachments(Filters=[{'Name': 'association.transit-gateway-route-table-id', 'Values': [new]}])['TransitGatewayAttachments'][0]['TransitGatewayAttachmentId'] == aid
    vpc2, subnets2 = network(api, '10.81.0.0/16')
    aid2 = attach(api, gid, vpc2, subnets2[:1])['TransitGatewayAttachmentId']
    assert {a['TransitGatewayAttachmentId'] for a in api.get_transit_gateway_route_table_associations(TransitGatewayRouteTableId=new)['Associations']} == {aid, aid2}
    other = api.create_transit_gateway()['TransitGateway']['Options']['AssociationDefaultRouteTableId']
    failure('InvalidParameterValue', api.enable_transit_gateway_route_table_propagation, TransitGatewayRouteTableId=other, TransitGatewayAttachmentId=aid)


def test_vpc_attachment_validation_scope_and_transactional_create(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    gateway = api.create_transit_gateway()['TransitGateway']
    gid = gateway['TransitGatewayId']
    table = gateway['Options']['AssociationDefaultRouteTableId']
    vpc, subnets = network(api)
    other_vpc, other_subnets = network(api, '10.81.0.0/16')
    same_zone = api.create_subnet(VpcId=vpc, CidrBlock='10.80.10.0/24', AvailabilityZone='us-east-1a')['Subnet']['SubnetId']
    for selected in [[], [subnets[0], subnets[0]], [subnets[0], same_zone], [other_subnets[0]]]:
        failure('InvalidParameterValue', api.create_transit_gateway_vpc_attachment, TransitGatewayId=gid, VpcId=vpc, SubnetIds=selected)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_attachment_membership BEFORE INSERT ON ec2_resources WHEN NEW.kind='transit-gateway-propagation' BEGIN SELECT RAISE(ABORT,'failed membership'); END")
    failure('InternalError', api.create_transit_gateway_vpc_attachment, TransitGatewayId=gid, VpcId=vpc, SubnetIds=[subnets[0]])
    assert api.describe_transit_gateway_vpc_attachments()['TransitGatewayVpcAttachments'] == []
    assert api.get_transit_gateway_route_table_associations(TransitGatewayRouteTableId=table)['Associations'] == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_attachment_membership')
    aid = attach(api, gid, vpc, subnets[:1])['TransitGatewayAttachmentId']
    failure('DuplicateTransitGatewayAttachment', api.create_transit_gateway_vpc_attachment, TransitGatewayId=gid, VpcId=vpc, SubnetIds=subnets[:1])
    failure('InvalidParameterValue', api.modify_transit_gateway_vpc_attachment, TransitGatewayAttachmentId=aid, RemoveSubnetIds=subnets[:1])
    failure('InvalidParameterValue', api.modify_transit_gateway_vpc_attachment, TransitGatewayAttachmentId=aid, AddSubnetIds=[same_zone])
    assert api.describe_transit_gateway_vpc_attachments()['TransitGatewayVpcAttachments'][0]['SubnetIds'] == subnets[:1]
    for other in [client(endpoint, account='222222222222'), client(endpoint, region='us-west-2')]:
        assert other.describe_transit_gateway_attachments()['TransitGatewayAttachments'] == []
        failure('InvalidTransitGatewayAttachmentID.NotFound', other.delete_transit_gateway_vpc_attachment, TransitGatewayAttachmentId=aid)


def test_vpc_attachment_pagination_and_disabled_defaults(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    gid = api.create_transit_gateway(Options={'DefaultRouteTableAssociation': 'disable', 'DefaultRouteTablePropagation': 'disable'})['TransitGateway']['TransitGatewayId']
    identifiers = []
    for index in range(6):
        vpc, subnets = network(api, f'10.{80 + index}.0.0/16')
        identifiers.append(attach(api, gid, vpc, subnets[:1])['TransitGatewayAttachmentId'])
    page = api.describe_transit_gateway_attachments(MaxResults=5)
    rest = api.describe_transit_gateway_attachments(NextToken=page['NextToken'])
    assert len(page['TransitGatewayAttachments']) == 5 and len(rest['TransitGatewayAttachments']) == 1
    assert {a['TransitGatewayAttachmentId'] for a in page['TransitGatewayAttachments'] + rest['TransitGatewayAttachments']} == set(identifiers)
    assert all('Association' not in a for a in page['TransitGatewayAttachments'])
    assert api.get_transit_gateway_attachment_propagations(TransitGatewayAttachmentId=identifiers[0])['TransitGatewayAttachmentPropagations'] == []
    failure('DependencyViolation', api.delete_transit_gateway, TransitGatewayId=gid)
    for aid in identifiers:
        api.delete_transit_gateway_vpc_attachment(TransitGatewayAttachmentId=aid)
    assert api.delete_transit_gateway(TransitGatewayId=gid)['TransitGateway']['State'] == 'deleted'
    failure('InvalidParameterValue', api.describe_transit_gateway_attachments, NextToken='bad')

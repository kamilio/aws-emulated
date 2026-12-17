import sqlite3

from test_ec2_acls import client, failure


def test_transit_gateway_default_switch_is_atomic_and_persistent(emulator):
    process, url, db = emulator()
    ec2 = client(url)
    gateway = ec2.create_transit_gateway(Description='primary', Options={
        'AmazonSideAsn': 4200000001, 'TransitGatewayCidrBlocks': ['10.0.0.0/24', 'fd00::/64']
    })['TransitGateway']
    key = gateway['TransitGatewayId']
    assert gateway['TransitGatewayArn'] == f'arn:aws:ec2:us-east-1:123456789012:transit-gateway/{key}'
    opts = gateway['Options']
    assert opts['AmazonSideAsn'] == 4200000001
    assert opts['TransitGatewayCidrBlocks'] == ['10.0.0.0/24', 'fd00::/64']
    original = opts['AssociationDefaultRouteTableId']
    assert opts['PropagationDefaultRouteTableId'] == original
    def read(tid):
        return ec2.describe_transit_gateway_route_tables(TransitGatewayRouteTableIds=[tid])['TransitGatewayRouteTables'][0]
    assert read(original)['DefaultAssociationRouteTable']
    failure('DependencyViolation', ec2.delete_transit_gateway_route_table, TransitGatewayRouteTableId=original)
    new = ec2.create_transit_gateway_route_table(TransitGatewayId=key)['TransitGatewayRouteTable']['TransitGatewayRouteTableId']
    other = ec2.create_transit_gateway()['TransitGateway']
    foreign = other['Options']['AssociationDefaultRouteTableId']
    failure('InvalidParameterValue', ec2.modify_transit_gateway, TransitGatewayId=key,
            Options={'AssociationDefaultRouteTableId':new, 'PropagationDefaultRouteTableId':foreign})
    assert read(original)['DefaultAssociationRouteTable'] and not read(new)['DefaultAssociationRouteTable']
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER fail_gateway BEFORE UPDATE ON ec2_resources WHEN NEW.kind='transit-gateway' BEGIN SELECT RAISE(ABORT,'failed write'); END")
    change = dict(TransitGatewayId=key, Description='moved', Options={
        'AssociationDefaultRouteTableId':new, 'PropagationDefaultRouteTableId':new,
        'RemoveTransitGatewayCidrBlocks':['fd00::/64'], 'AddTransitGatewayCidrBlocks':['10.1.0.0/16']})
    failure('InternalError', ec2.modify_transit_gateway, **change)
    assert read(original)['DefaultPropagationRouteTable'] and not read(new)['DefaultPropagationRouteTable']
    with sqlite3.connect(db) as conn:
        conn.execute('DROP TRIGGER fail_gateway')
    ec2.modify_transit_gateway(**change)
    process.kill()
    process.wait(timeout=15)
    emulator()
    updated = ec2.describe_transit_gateways(TransitGatewayIds=[key])['TransitGateways'][0]
    assert updated['Description'] == 'moved'
    assert updated['Options']['TransitGatewayCidrBlocks'] == ['10.0.0.0/24', '10.1.0.0/16']
    assert read(new)['DefaultAssociationRouteTable'] and read(new)['DefaultPropagationRouteTable']
    assert ec2.delete_transit_gateway_route_table(TransitGatewayRouteTableId=original)['TransitGatewayRouteTable']['State'] == 'deleted'
    assert ec2.delete_transit_gateway(TransitGatewayId=key)['TransitGateway']['State'] == 'deleted'
    assert ec2.describe_transit_gateway_route_tables()['TransitGatewayRouteTables'] == [read(foreign)]


def test_transit_gateway_filters_tags_scope_and_invalid_options(emulator):
    _, url, _ = emulator()
    ec2 = client(url)
    for options in [{'AmazonSideAsn': 10}, {'TransitGatewayCidrBlocks':['10.0.0.0/25']},
                    {'TransitGatewayCidrBlocks':['10.0.0.0/16', '10.0.0.0/24']}]:
        failure('InvalidParameterValue', ec2.create_transit_gateway, Options=options)
    opts = {'DefaultRouteTableAssociation':'disable', 'DefaultRouteTablePropagation':'disable'}
    ids = [ec2.create_transit_gateway(Options=opts)['TransitGateway']['TransitGatewayId'] for _ in range(6)]
    assert ec2.describe_transit_gateway_route_tables()['TransitGatewayRouteTables'] == []
    page = ec2.describe_transit_gateways(MaxResults=5)
    rest = ec2.describe_transit_gateways(NextToken=page['NextToken'])
    assert len(page['TransitGateways']) == 5 and len(rest['TransitGateways']) == 1
    assert {g['TransitGatewayId'] for g in page['TransitGateways']+rest['TransitGateways']} == set(ids)
    ec2.create_tags(Resources=[ids[0]], Tags=[{'Key':'team','Value':'backend'}])
    rows = ec2.describe_transit_gateways(Filters=[{'Name':'tag:team','Values':['backend']},
                                                {'Name':'options.amazon-side-asn','Values':['64512']}])
    assert [g['TransitGatewayId'] for g in rows['TransitGateways']] == ids[:1]
    for other in [client(url, account='111111111111'), client(url, region='eu-west-1')]:
        assert other.describe_transit_gateways()['TransitGateways'] == []
        failure('InvalidTransitGatewayID.NotFound', other.create_transit_gateway_route_table, TransitGatewayId=ids[0])

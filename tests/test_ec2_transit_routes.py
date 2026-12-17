from test_ec2_acls import client, failure


def gateway(api):
    gw = api.create_transit_gateway()['TransitGateway']
    return gw['TransitGatewayId'], gw['Options']['AssociationDefaultRouteTableId']


def search(api, table, name, *values, **options):
    return api.search_transit_gateway_routes(
        TransitGatewayRouteTableId=table, Filters=[{'Name':name, 'Values':list(values)}], **options)


def test_static_route_overrides_propagation_until_deleted(emulator):
    process, url, _ = emulator()
    api = client(url)
    gw, table = gateway(api)
    cidr = '10.78.0.0/16'
    vpc = api.create_vpc(CidrBlock=cidr)['Vpc']['VpcId']
    subnet = api.create_subnet(VpcId=vpc, CidrBlock='10.78.1.0/24')['Subnet']['SubnetId']
    attachment = api.create_transit_gateway_vpc_attachment(
        TransitGatewayId=gw, VpcId=vpc, SubnetIds=[subnet])['TransitGatewayVpcAttachment']
    aid = attachment['TransitGatewayAttachmentId']
    def exact():
        return search(api, table, 'route-search.exact-match', cidr)['Routes']
    propagated = exact()
    assert len(propagated) == 1 and propagated[0]['Type'] == 'propagated'
    assert propagated[0]['TransitGatewayAttachments'] == [
        {'TransitGatewayAttachmentId':aid, 'ResourceId':vpc, 'ResourceType':'vpc'}]
    request = dict(TransitGatewayRouteTableId=table, DestinationCidrBlock=cidr)
    failure('InvalidRoute.NotFound', api.delete_transit_gateway_route, **request)
    blackhole = api.create_transit_gateway_route(**request, Blackhole=True)['Route']
    assert blackhole['State'] == 'blackhole' and exact() == [blackhole]
    failure('RouteAlreadyExists', api.create_transit_gateway_route, **request, Blackhole=True)
    failure('InvalidParameterValue', api.replace_transit_gateway_route,
            **request, Blackhole=True, TransitGatewayAttachmentId=aid)
    assert exact() == [blackhole]
    active = api.replace_transit_gateway_route(**request, TransitGatewayAttachmentId=aid)['Route']
    assert active['State'] == 'active' and active['Type'] == 'static'
    process.kill()
    process.wait(timeout=15)
    emulator()
    assert exact() == [active]
    assert search(api, table, 'attachment.resource-id', vpc)['Routes'] == [active]
    api.delete_transit_gateway_route(**request)
    assert exact() == propagated
    api.disable_transit_gateway_route_table_propagation(
        TransitGatewayRouteTableId=table, TransitGatewayAttachmentId=aid)
    assert not exact()
    _, other = gateway(api)
    failure('InvalidParameterValue', api.create_transit_gateway_route, TransitGatewayRouteTableId=other,
            DestinationCidrBlock=cidr, TransitGatewayAttachmentId=aid)
    api.create_transit_gateway_route(**request, TransitGatewayAttachmentId=aid)
    api.delete_transit_gateway_vpc_attachment(TransitGatewayAttachmentId=aid)
    assert exact() == [blackhole]


def test_route_search_prefixes_paging_and_table_scope(emulator):
    _, url, _ = emulator()
    api = client(url)
    _, table = gateway(api)
    cidrs = ['0.0.0.0/0','10.0.0.0/8','10.1.0.0/16','10.1.2.0/24','10.2.0.0/16','::/0','fd00::/8']
    for cidr in cidrs:
        api.create_transit_gateway_route(TransitGatewayRouteTableId=table, DestinationCidrBlock=cidr, Blackhole=True)
    def matching(mode, *queries):
        return {r['DestinationCidrBlock'] for r in search(api, table, 'route-search.'+mode, *queries)['Routes']}
    assert matching('longest-prefix-match','10.1.2.9/32','fd21::2/128') == {'10.1.2.0/24','fd00::/8'}
    assert matching('longest-prefix-match','10.1.7.4/32') == {'10.1.0.0/16'}
    assert matching('supernet-of-match','10.1.2.0/28') == set(cidrs[:4])
    assert matching('subnet-of-match','10.0.0.0/9') == set(cidrs[2:5])
    assert matching('exact-match','10.1.2.0/28') == set()
    page = search(api, table, 'state','blackhole', MaxResults=5)
    assert page['AdditionalRoutesAvailable'] and len(page['Routes']) == 5
    rest = search(api, table, 'state','blackhole', NextToken=page['NextToken'])
    assert not rest['AdditionalRoutesAvailable'] and len(rest['Routes']) == 2
    assert {r['DestinationCidrBlock'] for r in page['Routes'] + rest['Routes']} == set(cidrs)
    failure('InvalidParameterValue', api.create_transit_gateway_route, TransitGatewayRouteTableId=table,
            DestinationCidrBlock='invalid', Blackhole=True)
    failure('InvalidRouteTableID.NotFound', client(url, region='eu-west-1').search_transit_gateway_routes,
            TransitGatewayRouteTableId=table, Filters=[{'Name':'type','Values':['static']}])


def test_vpc_route_target_tracks_gateway_attachment_and_replacement(emulator):
    _, url, _ = emulator()
    api = client(url)
    vpc = api.create_vpc(CidrBlock='10.33.0.0/16')['Vpc']['VpcId']
    subnet = api.create_subnet(VpcId=vpc, CidrBlock='10.33.0.0/24')['Subnet']['SubnetId']
    table = api.create_route_table(VpcId=vpc)['RouteTable']['RouteTableId']
    first, _ = gateway(api)
    second, _ = gateway(api)
    route = dict(RouteTableId=table, DestinationCidrBlock='192.168.0.0/16')
    def attach(gw):
        response = api.create_transit_gateway_vpc_attachment(TransitGatewayId=gw, VpcId=vpc, SubnetIds=[subnet])
        return response['TransitGatewayVpcAttachment']['TransitGatewayAttachmentId']
    def target():
        routes = api.describe_route_tables(RouteTableIds=[table])['RouteTables'][0]['Routes']
        selected = next(r for r in routes if r.get('DestinationCidrBlock') == route['DestinationCidrBlock'])
        return selected['TransitGatewayId'], selected['State']
    failure('InvalidParameterValue', api.create_route, TransitGatewayId=first, **route)
    aid = attach(first)
    api.create_route(TransitGatewayId=first, **route)
    assert target() == (first, 'active')
    failure('InvalidParameterValue', api.replace_route, TransitGatewayId=second, **route)
    assert target() == (first, 'active')
    api.delete_transit_gateway_vpc_attachment(TransitGatewayAttachmentId=aid)
    assert target() == (first, 'blackhole')
    attach(second)
    api.replace_route(TransitGatewayId=second, **route)
    assert target() == (second, 'active')
    api.delete_route(**route)

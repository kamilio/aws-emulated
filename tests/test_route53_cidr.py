from test_route53 import client
from test_launch_templates import error


def edit(location, *blocks, action='PUT'):
    return {'LocationName': location, 'Action': action, 'CidrList': list(blocks)}


def test_cidr_lifecycle_versions_atomicity_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_cidr_collection(Name='offices', CallerReference='office-request')
    collection = created['Collection']
    identifier = collection['Id']
    assert collection['Version'] == 1
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    assert created['Location'].endswith('/cidrcollection/' + identifier)
    assert api.create_cidr_collection(Name='offices', CallerReference='office-request')['Collection'] == collection
    error('CidrCollectionAlreadyExistsException', api.create_cidr_collection, Name='offices', CallerReference='another')
    error('CidrCollectionAlreadyExistsException', api.create_cidr_collection, Name='different', CallerReference='office-request')
    assert api.list_cidr_locations(CollectionId=identifier)['CidrLocations'] == []
    changed = api.change_cidr_collection(Id=identifier, CollectionVersion=1, Changes=[edit('west', '192.0.2.0/24', '2001:db8::/32')])
    assert api.get_change(Id=changed['Id'])['ChangeInfo']['Status'] == 'INSYNC'
    assert api.list_cidr_collections()['CidrCollections'][0]['Version'] == 2
    error('CidrCollectionVersionMismatchException', api.change_cidr_collection, Id=identifier, CollectionVersion=1, Changes=[edit('east', '198.51.100.0/24')])
    before = api.list_cidr_blocks(CollectionId=identifier)['CidrBlocks']
    error('CidrBlockInUseException', api.change_cidr_collection, Id=identifier, Changes=[edit('east', '198.51.100.0/24', '192.0.2.0/24')])
    error('InvalidInput', api.change_cidr_collection, Id=identifier, Changes=[edit('east', '198.51.100.0/24', 'invalid')])
    assert api.list_cidr_blocks(CollectionId=identifier)['CidrBlocks'] == before
    assert api.list_cidr_collections()['CidrCollections'][0]['Version'] == 2
    api.change_cidr_collection(Id=identifier, CollectionVersion=2, Changes=[edit('east', '192.0.2.0/24'), edit('west', '192.0.2.0/24', action='DELETE_IF_EXISTS')])
    assert api.list_cidr_blocks(CollectionId=identifier, LocationName='east')['CidrBlocks'] == [{'CidrBlock': '192.0.2.0/24', 'LocationName': 'east'}]
    error('CidrCollectionInUseException', api.delete_cidr_collection, Id=identifier)
    error('NoSuchCidrLocationException', api.list_cidr_blocks, CollectionId=identifier, LocationName='missing')
    assert client(endpoint, region='eu-west-1').list_cidr_collections()['CidrCollections'][0]['Version'] == 3
    assert client(endpoint, key='222222222222').list_cidr_collections()['CidrCollections'] == []
    error('NoSuchCidrCollectionException', client(endpoint, key='222222222222').list_cidr_locations, CollectionId=identifier)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.list_cidr_collections()['CidrCollections'][0]['Version'] == 3
    api.change_cidr_collection(Id=identifier, Changes=[edit('east', '192.0.2.0/24', action='DELETE_IF_EXISTS'), edit('west', '2001:db8::/32', action='DELETE_IF_EXISTS')])
    assert api.list_cidr_locations(CollectionId=identifier)['CidrLocations'] == []
    api.delete_cidr_collection(Id=identifier)
    error('NoSuchCidrCollectionException', api.delete_cidr_collection, Id=identifier)


def test_cidr_pagination_scope_and_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ids = [api.create_cidr_collection(Name=f'collection-{i}', CallerReference=f'request-{i}')['Collection']['Id'] for i in range(3)]
    rows = [row for page in api.get_paginator('list_cidr_collections').paginate(PaginationConfig={'PageSize': '1'}) for row in page['CidrCollections']]
    assert {row['Id'] for row in rows} == set(ids)
    api.change_cidr_collection(Id=ids[0], Changes=[edit('west', '192.0.2.0/24', '2001:db8::/32'), edit('east', '198.51.100.0/24')])
    locations = [row for page in api.get_paginator('list_cidr_locations').paginate(CollectionId=ids[0], PaginationConfig={'PageSize': '1'}) for row in page['CidrLocations']]
    assert locations == [{'LocationName': 'east'}, {'LocationName': 'west'}]
    blocks = [row for page in api.get_paginator('list_cidr_blocks').paginate(CollectionId=ids[0], PaginationConfig={'PageSize': '1'}) for row in page['CidrBlocks']]
    assert len(blocks) == 3
    page = api.list_cidr_blocks(CollectionId=ids[0], LocationName='west', MaxResults='1')
    error('InvalidInput', api.list_cidr_blocks, CollectionId=ids[0], LocationName='east', NextToken=page['NextToken'])
    error('InvalidInput', api.list_cidr_locations, CollectionId=ids[0], NextToken=page['NextToken'])
    error('InvalidInput', api.list_cidr_collections, NextToken='unknown')
    error('InvalidInput', api.list_cidr_collections, MaxResults='0')
    error('InvalidInput', api.create_cidr_collection, Name='invalid name', CallerReference='bad-name')
    error('InvalidInput', api.change_cidr_collection, Id=ids[0], Changes=[edit('*', '192.0.2.0/24')])
    for block in ('0.0.0.0/0', '192.0.2.0/25', '::/0', '2001:db8::/49', '2001:db8::/129'):
        error('InvalidInput', api.change_cidr_collection, Id=ids[0], Changes=[edit('west', block)])
    api.change_cidr_collection(Id=ids[1], Changes=[edit('edge', '0.0.0.0/1', '::/1', '2001:db8::/48')])
    assert len(api.list_cidr_blocks(CollectionId=ids[1])['CidrBlocks']) == 3


def test_ip_based_answers_follow_live_collection_and_edns_prefixes(emulator):
    import dns.edns
    import dns.message
    import dns.query
    from test_route53 import change, record
    from test_route53_dns import start, values

    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='routing.test', CallerReference='zone')['HostedZone']['Id']
    collection = api.create_cidr_collection(Name='sites', CallerReference='sites')['Collection']['Id']
    api.change_cidr_collection(Id=collection, Changes=[
        edit('wide', '192.0.0.0/16'), edit('office', '192.0.2.0/24', '2001:db8::/32')])
    name = 'api.routing.test'
    records = [dict(record(name, values=[f'198.51.100.{i}']), SetIdentifier=str(i),
                    CidrRoutingConfig=dict(CollectionId=collection, LocationName=location))
               for i, location in enumerate(['*', 'wide', 'office'], 1)]
    change(api, zone, *(('CREATE', r) for r in records))
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', dict(records[1], SetIdentifier='duplicate'))))
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', record(name))))

    def answer(**params):
        return api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A', **params)['RecordData']

    assert answer(ResolverIP='192.0.2.44') == ['198.51.100.3']
    assert answer(ResolverIP='203.0.113.8') == ['198.51.100.1']
    assert answer(ResolverIP='192.0.2.44', EDNS0ClientSubnetIP='192.0.2.44',
                  EDNS0ClientSubnetMask='16') == ['198.51.100.2']
    assert answer(EDNS0ClientSubnetIP='2001:db8::1') == ['198.51.100.3']
    assert answer(EDNS0ClientSubnetIP='2001:db8::1', EDNS0ClientSubnetMask='24') == ['198.51.100.1']
    error('InvalidInput', answer, EDNS0ClientSubnetIP='192.0.2.44', EDNS0ClientSubnetMask='33')
    error('InvalidInput', answer, ResolverIP='invalid')
    for transport in (dns.query.udp, dns.query.tcp):
        for mask, expected in [(24, 3), (16, 2), (8, 1)]:
            msg = dns.message.make_query(name, 'A', options=[dns.edns.ECSOption('192.0.2.44', mask)])
            assert values(transport(msg, host, port=port, timeout=5)) == {f'198.51.100.{expected}'}
    api.change_cidr_collection(Id=collection, Changes=[
        edit('office', '192.0.2.0/24', action='DELETE_IF_EXISTS')])
    assert answer(ResolverIP='192.0.2.44') == ['198.51.100.2']
    change(api, zone, *(('DELETE', r) for r in records))

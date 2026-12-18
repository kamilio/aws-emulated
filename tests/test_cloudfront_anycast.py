import concurrent.futures
import ipaddress
import sqlite3

from botocore.exceptions import ClientError

from test_cloudfront import client, config, failure


def test_anycast_lifecycle_tags_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.list_anycast_ip_lists()['AnycastIpLists']['Quantity'] == 0
    created = api.create_anycast_ip_list(Name='local-anycast', IpCount=21,
        Tags={'Items': [{'Key': 'environment', 'Value': 'local & 🦀'}]})
    assert created['ResponseMetadata']['HTTPStatusCode'] == 202
    doc = created['AnycastIpList']
    identifier, arn = doc['Id'], doc['Arn']
    assert arn == f'arn:aws:cloudfront::000000000000:anycast-ip-list/{identifier}'
    assert doc['Name'] == 'local-anycast'
    assert doc['IpCount'] == 21 and doc['IpAddressType'] == 'ipv4'
    assert len(set(doc['AnycastIps'])) == 21
    assert all(ipaddress.ip_address(ip).version == 4 for ip in doc['AnycastIps'])
    assert all(not ipaddress.ip_address(ip).is_global for ip in doc['AnycastIps'])
    assert api.get_anycast_ip_list(Id=identifier)['AnycastIpList'] == doc
    assert client(endpoint, region='eu-west-1').get_anycast_ip_list(Id=identifier)['ETag'] == created['ETag']
    other = client(endpoint, key='111111111111')
    failure('EntityNotFound', other.get_anycast_ip_list, Id=identifier)
    assert other.list_anycast_ip_lists()['AnycastIpLists']['Quantity'] == 0
    china = client(endpoint, region='cn-north-1')
    china.meta.events.register('before-sign.cloudfront', lambda request, **kw: request.context.update(signing={'region': 'cn-north-1'}))
    failure('EntityNotFound', china.get_anycast_ip_list, Id=identifier)
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'environment', 'Value': 'local & 🦀'}]
    api.tag_resource(Resource=arn, Tags={'Items': [{'Key': 'owner', 'Value': 'native'}]})
    api.untag_resource(Resource=arn, TagKeys={'Items': ['environment']})
    assert api.get_anycast_ip_list(Id=identifier)['ETag'] == created['ETag']
    updated = api.update_anycast_ip_list(Id=identifier, IfMatch=created['ETag'], IpAddressType='dualstack')
    assert updated['ETag'] != created['ETag']
    changed = updated['AnycastIpList']
    assert changed['IpAddressType'] == 'dualstack'
    assert {ipaddress.ip_address(ip).version for ip in changed['AnycastIps']} == {4, 6}
    assert all(not ipaddress.ip_address(ip).is_global for ip in changed['AnycastIps'])
    assert set(doc['AnycastIps']).issubset(changed['AnycastIps'])
    assert changed['LastModifiedTime'] >= doc['LastModifiedTime']
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_anycast_ip_list(Id=identifier)['AnycastIpList'] == changed
    assert api.get_anycast_ip_list(Id=identifier)['ETag'] == updated['ETag']
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'owner', 'Value': 'native'}]
    failure('InvalidIfMatchVersion', api.delete_anycast_ip_list, Id=identifier, IfMatch=created['ETag'])
    api.delete_anycast_ip_list(Id=identifier, IfMatch=updated['ETag'])
    failure('EntityNotFound', api.get_anycast_ip_list, Id=identifier)
    failure('NoSuchResource', api.list_tags_for_resource, Resource=arn)
    assert api.list_anycast_ip_lists()['AnycastIpLists']['Quantity'] == 0


def test_anycast_pagination_validation_and_version_race(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_anycast_ip_list(Name='first', IpCount=21)
    identifier = created['AnycastIpList']['Id']
    failure('EntityAlreadyExists', api.create_anycast_ip_list, Name='first', IpCount=21)
    for args in [{'Name': 'invalid name', 'IpCount': 21}, {'Name': 'count', 'IpCount': 1},
                 {'Name': 'type', 'IpCount': 21, 'IpAddressType': 'invalid'}]:
        failure('InvalidArgument', api.create_anycast_ip_list, **args)
    for operation in [api.get_anycast_ip_list, api.delete_anycast_ip_list, api.update_anycast_ip_list]:
        args = {'Id': 'missing'}
        if operation != api.get_anycast_ip_list:
            args['IfMatch'] = created['ETag']
        if operation == api.update_anycast_ip_list:
            args['IpAddressType'] = 'ipv6'
        failure('EntityNotFound', operation, **args)
    failure('InvalidIfMatchVersion', api.delete_anycast_ip_list, Id=identifier, IfMatch='stale')
    failure('InvalidArgument', api.update_anycast_ip_list, Id=identifier, IfMatch=created['ETag'], IpAddressType='invalid')
    assert api.get_anycast_ip_list(Id=identifier)['ETag'] == created['ETag']
    ids = {identifier}
    for name in ['second', 'third']:
        ids.add(api.create_anycast_ip_list(Name=name, IpCount=21)['AnycastIpList']['Id'])
    rows, marker = [], None
    while True:
        page = api.list_anycast_ip_lists(MaxItems=1, **({'Marker': marker} if marker else {}))['AnycastIpLists']
        assert page['MaxItems'] == 1 and page['Quantity'] == 1
        rows.extend(page['Items'])
        if not page['IsTruncated']:
            break
        assert page['NextMarker'] != marker
        marker = page['NextMarker']
    assert len(rows) == 3 and {row['Id'] for row in rows} == ids
    assert all(row['ETag'] for row in rows)
    failure('InvalidArgument', api.list_anycast_ip_lists, MaxItems=-1)
    failure('InvalidArgument', api.list_anycast_ip_lists, Marker='unknown')

    def update(kind):
        try:
            return api.update_anycast_ip_list(Id=identifier, IfMatch=created['ETag'], IpAddressType=kind)
        except ClientError as error:
            return error.response

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(update, ['ipv6', 'dualstack']))
    winners = [result for result in results if 'AnycastIpList' in result]
    failures = [result for result in results if 'Error' in result]
    assert len(winners) == len(failures) == 1
    assert failures[0]['Error']['Code'] == 'InvalidIfMatchVersion'
    assert api.get_anycast_ip_list(Id=identifier)['ETag'] == winners[0]['ETag']


def test_anycast_distribution_associations_and_in_use_delete(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_anycast_ip_list(Name='associated', IpCount=21)
    identifier = created['AnycastIpList']['Id']
    cfg = config()
    cfg['AnycastIpListId'] = identifier
    first = api.create_distribution(DistributionConfig=cfg)
    cfg['CallerReference'] = 'second'
    second = api.create_distribution(DistributionConfig=cfg)
    page = api.list_distributions_by_anycast_ip_list_id(AnycastIpListId=identifier, MaxItems='1')['DistributionList']
    assert page['Quantity'] == 1 and page['IsTruncated']
    tail = api.list_distributions_by_anycast_ip_list_id(AnycastIpListId=identifier, Marker=page['NextMarker'])['DistributionList']
    assert {item['Id'] for item in page['Items'] + tail['Items']} == {first['Distribution']['Id'], second['Distribution']['Id']}
    failure('CannotDeleteEntityWhileInUse', api.delete_anycast_ip_list, Id=identifier, IfMatch=created['ETag'])
    failure('EntityNotFound', api.list_distributions_by_anycast_ip_list_id, AnycastIpListId='missing')
    for distribution in [first, second]:
        dist = distribution['Distribution']['Id']
        current = api.get_distribution_config(Id=dist)
        current['DistributionConfig'].pop('AnycastIpListId')
        api.update_distribution(Id=dist, IfMatch=current['ETag'], DistributionConfig=current['DistributionConfig'])
    assert api.list_distributions_by_anycast_ip_list_id(AnycastIpListId=identifier)['DistributionList']['Quantity'] == 0
    api.delete_anycast_ip_list(Id=identifier, IfMatch=created['ETag'])
    cfg['CallerReference'] = 'deleted-list'
    failure('EntityNotFound', api.create_distribution, DistributionConfig=cfg)


def test_distribution_connection_mode_filter_and_pagination(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    default = api.create_distribution(DistributionConfig=config())['Distribution']['Id']
    cfg = config('explicit-direct')
    cfg['ConnectionMode'] = 'direct'
    explicit = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    page = api.list_distributions_by_connection_mode(ConnectionMode='direct', MaxItems=1)['DistributionList']
    assert page['Quantity'] == 1 and page['IsTruncated']
    tail = api.list_distributions_by_connection_mode(ConnectionMode='direct', Marker=page['NextMarker'])['DistributionList']
    assert not tail['IsTruncated']
    assert {item['Id'] for item in page['Items'] + tail['Items']} == {default, explicit}
    assert api.list_distributions_by_connection_mode(ConnectionMode='tenant-only')['DistributionList']['Quantity'] == 0
    assert client(endpoint, key='111111111111').list_distributions_by_connection_mode(ConnectionMode='direct')['DistributionList']['Quantity'] == 0
    failure('InvalidArgument', api.list_distributions_by_connection_mode, ConnectionMode='invalid')
    failure('InvalidArgument', api.list_distributions_by_connection_mode, ConnectionMode='direct', MaxItems=-1)
    failure('InvalidArgument', api.list_distributions_by_connection_mode, ConnectionMode='direct', Marker='unknown')

    cfg = config('tenant')
    cfg['ConnectionMode'] = 'tenant-only'
    tenant = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    listing = api.list_distributions_by_connection_mode(ConnectionMode='tenant-only')['DistributionList']
    assert [(row['Id'], row['ConnectionMode']) for row in listing['Items']] == [(tenant, 'tenant-only')]
    assert api.list_distributions_by_connection_mode(ConnectionMode='direct')['DistributionList']['Quantity'] == 2
    failure('InvalidArgument', api.create_distribution, DistributionConfig=dict(config('bad'), ConnectionMode='other'))


def test_anycast_disjoint_allocations_and_invalid_bindings(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    first, second = [api.create_anycast_ip_list(Name=name, IpCount=3, IpAddressType='ipv6')['AnycastIpList']
                     for name in ['primary', 'secondary']]
    assert len(first['AnycastIps']) == len(second['AnycastIps']) == 3
    assert set(first['AnycastIps']).isdisjoint(second['AnycastIps'])
    assert all(ipaddress.ip_address(ip).version == 6 for ip in first['AnycastIps'])
    assert api.list_distributions_by_anycast_ip_list_id(AnycastIpListId=first['Id'])['DistributionList']['Quantity'] == 0
    foreign = client(endpoint, key='111111111111')
    for owner, identifier in [(api, 'missing'), (foreign, first['Id'])]:
        failure('EntityNotFound', owner.create_distribution,
                DistributionConfig=dict(config('invalid'), AnycastIpListId=identifier))
        assert owner.list_distributions()['DistributionList']['Quantity'] == 0
    failure('UnsupportedOperation', api.create_anycast_ip_list, Name='pool', IpCount=3,
            IpamCidrConfigs=[{'Cidr': '192.0.2.0/24', 'IpamPoolArn': 'arn:aws:ec2:us-east-1:000000000000:ipam-pool/ipam-pool-123'}])
    assert api.list_anycast_ip_lists()['AnycastIpLists']['Quantity'] == 2


def test_existing_binding_before_anycast_catalog(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint)
    cfg = config()
    created = api.create_distribution(DistributionConfig=cfg)
    identifier = created['Distribution']['Id']
    process.terminate()
    process.wait(timeout=10)
    # Emulate a distribution stored before lists were managed locally.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE cloudfront_distributions SET document=json_set(document, '$.DistributionConfig.AnycastIpListId', 'legacy') WHERE id=?", (identifier,))
    emulator()
    current = api.get_distribution_config(Id=identifier)
    cfg = current['DistributionConfig']
    cfg['Comment'] = 'retain old binding'
    api.update_distribution(Id=identifier, IfMatch=current['ETag'], DistributionConfig=cfg)
    assert api.list_distributions_by_anycast_ip_list_id(AnycastIpListId='legacy')['DistributionList']['Quantity'] == 1
    failure('EntityNotFound', api.create_distribution, DistributionConfig=dict(cfg, CallerReference='new'))

import copy

import pytest

from test_cloudfront import client, config, failure


def endpoint_config(name='local-origin'):
    return {'Name': name,
            'Arn': f'arn:aws:elasticloadbalancing:us-east-1:000000000000:loadbalancer/app/{name}/0123456789abcdef',
            'HTTPPort': 80, 'HTTPSPort': 443, 'OriginProtocolPolicy': 'https-only',
            'IpAddressType': 'ipv4',
            'OriginSslProtocols': {'Quantity': 1, 'Items': ['TLSv1.2']}}


def test_vpc_origin_lifecycle_tags_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.list_vpc_origins()['VpcOriginList']['Quantity'] == 0
    cfg = endpoint_config()
    tags = {'Items': [{'Key': 'environment', 'Value': 'local & 🦀'}]}
    created = api.create_vpc_origin(VpcOriginEndpointConfig=cfg, Tags=tags)
    assert created['ResponseMetadata']['HTTPStatusCode'] == 202
    doc = created['VpcOrigin']
    identifier, arn = doc['Id'], doc['Arn']
    assert arn == f'arn:aws:cloudfront::000000000000:vpcorigin/{identifier}'
    assert doc['Status'] == 'Deployed'
    assert doc['VpcOriginEndpointConfig'] == cfg
    assert doc['CreatedTime'] <= doc['LastModifiedTime']
    current = api.get_vpc_origin(Id=identifier)
    assert current['VpcOrigin'] == doc and current['ETag'] == created['ETag']
    assert client(endpoint, region='eu-west-1').get_vpc_origin(Id=identifier)['VpcOrigin'] == doc
    other = client(endpoint, key='111111111111')
    failure('EntityNotFound', other.get_vpc_origin, Id=identifier)
    failure('EntityNotFound', other.update_vpc_origin, Id=identifier, IfMatch=created['ETag'], VpcOriginEndpointConfig=cfg)
    failure('EntityNotFound', other.delete_vpc_origin, Id=identifier, IfMatch=created['ETag'])
    assert other.list_vpc_origins()['VpcOriginList']['Quantity'] == 0
    assert api.list_tags_for_resource(Resource=arn)['Tags'] == tags
    api.tag_resource(Resource=arn, Tags={'Items': [{'Key': 'owner', 'Value': 'native'}]})
    api.untag_resource(Resource=arn, TagKeys={'Items': ['environment']})
    assert api.get_vpc_origin(Id=identifier)['ETag'] == created['ETag']
    cfg.update(Name='renamed', HTTPPort=8080, OriginProtocolPolicy='match-viewer')
    updated = api.update_vpc_origin(Id=identifier, IfMatch=created['ETag'], VpcOriginEndpointConfig=cfg)
    changed = updated['VpcOrigin']
    assert updated['ETag'] != created['ETag']
    assert changed['VpcOriginEndpointConfig'] == cfg
    assert changed['CreatedTime'] == doc['CreatedTime']
    assert changed['LastModifiedTime'] >= doc['LastModifiedTime']
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_vpc_origin(Id=identifier)['VpcOrigin'] == changed
    assert api.get_vpc_origin(Id=identifier)['ETag'] == updated['ETag']
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'owner', 'Value': 'native'}]
    failure('PreconditionFailed', api.delete_vpc_origin, Id=identifier, IfMatch=created['ETag'])
    deleted = api.delete_vpc_origin(Id=identifier, IfMatch=updated['ETag'])
    assert deleted['ResponseMetadata']['HTTPStatusCode'] == 202
    assert deleted['VpcOrigin']['Status'] == 'Deleted'
    failure('EntityNotFound', api.get_vpc_origin, Id=identifier)
    failure('NoSuchResource', api.list_tags_for_resource, Resource=arn)
    assert api.list_vpc_origins()['VpcOriginList']['Quantity'] == 0


def test_vpc_origin_pagination_and_failed_writes(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_vpc_origin(VpcOriginEndpointConfig=endpoint_config())
    identifier = created['VpcOrigin']['Id']
    failure('EntityAlreadyExists', api.create_vpc_origin, VpcOriginEndpointConfig=endpoint_config())
    failure('EntityNotFound', api.get_vpc_origin, Id='missing')
    failure('EntityNotFound', api.delete_vpc_origin, Id='missing', IfMatch=created['ETag'])
    failure('EntityNotFound', api.update_vpc_origin, Id='missing', IfMatch=created['ETag'], VpcOriginEndpointConfig=endpoint_config())
    failure('PreconditionFailed', api.update_vpc_origin, Id=identifier, IfMatch='stale', VpcOriginEndpointConfig=endpoint_config('changed'))
    failure('InvalidIfMatchVersion', api.delete_vpc_origin, Id=identifier, IfMatch='')
    assert api.get_vpc_origin(Id=identifier)['VpcOrigin'] == created['VpcOrigin']
    ids = {identifier}
    for name in ['second', 'third']:
        ids.add(api.create_vpc_origin(VpcOriginEndpointConfig=endpoint_config(name))['VpcOrigin']['Id'])
    rows, marker = [], None
    for _ in range(4):
        page = api.list_vpc_origins(MaxItems='1', **({'Marker': marker} if marker else {}))['VpcOriginList']
        assert page['Quantity'] == len(page['Items']) == 1
        rows.extend(page['Items'])
        if not page.get('NextMarker'):
            break
        assert page['NextMarker'] != marker
        marker = page['NextMarker']
    assert len(rows) == 3 and {row['Id'] for row in rows} == ids
    assert all(row['Arn'] and row['Name'] and row['Status'] == 'Deployed' for row in rows)
    failure('InvalidArgument', api.list_vpc_origins, MaxItems='-1')
    failure('InvalidArgument', api.list_vpc_origins, Marker='unknown')


@pytest.mark.parametrize('changes', [
    {'Arn': 'not-an-arn'},
    {'Arn': 'arn:aws:s3:::bucket'},
    {'Arn': 'arn:aws:ec2:us-east-1:111111111111:instance/i-0123456789abcdef0'},
    {'HTTPPort': 65536},
    {'HTTPSPort': 65536},
    {'OriginProtocolPolicy': 'invalid'},
    {'OriginSslProtocols': {'Quantity': 2, 'Items': ['TLSv1.2']}},
    {'OriginSslProtocols': {'Quantity': 1, 'Items': ['TLSv9']}},
])
def test_vpc_origin_validation_is_atomic(emulator, changes):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_vpc_origin(VpcOriginEndpointConfig=endpoint_config())
    identifier = created['VpcOrigin']['Id']
    invalid = endpoint_config('invalid')
    invalid.update(changes)
    code = 'InconsistentQuantities' if changes.get('OriginSslProtocols', {}).get('Quantity') == 2 else 'InvalidArgument'
    failure(code, api.create_vpc_origin, VpcOriginEndpointConfig=invalid)
    failure(code, api.update_vpc_origin, Id=identifier, IfMatch=created['ETag'], VpcOriginEndpointConfig=invalid)
    assert api.get_vpc_origin(Id=identifier)['VpcOrigin'] == created['VpcOrigin']
    assert api.get_vpc_origin(Id=identifier)['ETag'] == created['ETag']
    assert api.list_vpc_origins()['VpcOriginList']['Quantity'] == 1


def test_vpc_origin_distribution_references_pagination_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_vpc_origin(VpcOriginEndpointConfig=endpoint_config())
    identifier = created['VpcOrigin']['Id']
    listing = api.list_distributions_by_vpc_origin_id
    owned = api.list_distributions_by_owned_resource
    arn = created['VpcOrigin']['Arn']
    assert owned(ResourceArn=arn)['DistributionList']['Quantity'] == 0
    assert listing(VpcOriginId=identifier)['DistributionIdList']['Quantity'] == 0
    ids = []
    for index in range(3):
        cfg = config(str(index))
        origin = cfg['Origins']['Items'][0]
        origin.pop('CustomOriginConfig')
        origin['VpcOriginConfig'] = {'VpcOriginId': identifier, 'OriginReadTimeout': 30, 'OriginKeepaliveTimeout': 5}
        if index == 1:
            duplicate = copy.deepcopy(origin)
            duplicate['Id'] = 'second-reference'
            cfg['Origins']['Items'].append(duplicate)
            cfg['Origins']['Quantity'] = 2
        ids.append(api.create_distribution(DistributionConfig=cfg)['Distribution']['Id'])
    api.create_distribution(DistributionConfig=config('unrelated'))
    rows, marker = [], ''
    for _ in range(4):
        page = listing(VpcOriginId=identifier, MaxItems='1', Marker=marker)['DistributionIdList']
        assert page['Quantity'] == len(page['Items']) == 1
        rows.extend(page['Items'])
        if not page['IsTruncated']:
            break
        marker = page['NextMarker']
    assert rows == sorted(ids)
    first = owned(ResourceArn=arn, MaxItems='2')['DistributionList']
    assert first['IsTruncated'] and first['Quantity'] == 2
    assert first['NextMarker'] == sorted(ids)[1]
    last = owned(ResourceArn=arn, Marker=first['NextMarker'])['DistributionList']
    assert not last['IsTruncated'] and last['Quantity'] == 1
    assert first['Items'] + last['Items'] == [
        {'DistributionId': dist, 'OwnerAccountId': '000000000000'} for dist in sorted(ids)]
    failure('InvalidArgument', owned, ResourceArn=arn, Marker='unknown')
    failure('InvalidArgument', owned, ResourceArn='not-an-arn')
    failure('InvalidArgument', client(endpoint, key='111111111111').list_distributions_by_owned_resource,
            ResourceArn=arn)
    failure('EntityNotFound', owned, ResourceArn=arn + 'missing')
    failure('EntityNotFound', listing, VpcOriginId='missing')
    failure('EntityNotFound', client(endpoint, key='111111111111').list_distributions_by_vpc_origin_id, VpcOriginId=identifier)
    failure('InvalidArgument', listing, VpcOriginId=identifier, Marker='unknown')
    failure('InvalidArgument', listing, VpcOriginId=identifier, MaxItems='0')
    failure('CannotDeleteEntityWhileInUse', api.delete_vpc_origin, Id=identifier, IfMatch=created['ETag'])
    failure('CannotUpdateEntityWhileInUse', api.update_vpc_origin, Id=identifier, IfMatch=created['ETag'], VpcOriginEndpointConfig=endpoint_config('moved'))
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert listing(VpcOriginId=identifier)['DistributionIdList']['Items'] == sorted(ids)
    assert owned(ResourceArn=arn)['DistributionList']['Quantity'] == 3
    for distribution in ids:
        current = api.get_distribution_config(Id=distribution)
        cfg = current['DistributionConfig']
        cfg['Origins'] = config()['Origins']
        api.update_distribution(Id=distribution, IfMatch=current['ETag'], DistributionConfig=cfg)
    assert listing(VpcOriginId=identifier)['DistributionIdList']['Quantity'] == 0
    assert owned(ResourceArn=arn)['DistributionList']['Quantity'] == 0
    api.delete_vpc_origin(Id=identifier, IfMatch=created['ETag'])
    failure('EntityNotFound', owned, ResourceArn=arn)


def test_vpc_origin_distribution_rejects_missing_or_foreign_binding(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    identifier = api.create_vpc_origin(VpcOriginEndpointConfig=endpoint_config())['VpcOrigin']['Id']
    for owner, binding in [(api, 'missing'), (client(endpoint, key='111111111111'), identifier)]:
        cfg = config()
        origin = cfg['Origins']['Items'][0]
        origin.pop('CustomOriginConfig')
        origin['VpcOriginConfig'] = {'VpcOriginId': binding}
        failure('EntityNotFound', owner.create_distribution, DistributionConfig=cfg)
        assert owner.list_distributions()['DistributionList']['Quantity'] == 0


def test_distribution_vpc_timeouts_and_exclusive_origin_config(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    target = endpoint_config()
    del target['IpAddressType']
    target['Arn'] = target['Arn'].replace('loadbalancer/app/', 'loadbalancer/net/')
    doc = api.create_vpc_origin(VpcOriginEndpointConfig=target)['VpcOrigin']
    assert doc['VpcOriginEndpointConfig']['IpAddressType'] == 'ipv4'
    cfg = config()
    origin = cfg['Origins']['Items'][0]
    binding = dict(VpcOriginId=doc['Id'], OwnerAccountId=doc['AccountId'])
    origin['VpcOriginConfig'] = binding
    failure('InvalidArgument', api.create_distribution, DistributionConfig=cfg)
    del origin['CustomOriginConfig']
    for changes in [dict(OriginReadTimeout=0), dict(OriginKeepaliveTimeout=301)]:
        origin['VpcOriginConfig'] = binding | changes
        failure('InvalidArgument', api.create_distribution, DistributionConfig=cfg)
    origin['VpcOriginConfig'] = binding | dict(OriginReadTimeout=10)
    origin['ResponseCompletionTimeout'] = 9
    failure('InvalidArgument', api.create_distribution, DistributionConfig=cfg)
    origin['ResponseCompletionTimeout'] = 10
    api.create_distribution(DistributionConfig=cfg)
    assert api.list_distributions_by_vpc_origin_id(VpcOriginId=doc['Id'])['DistributionIdList']['Quantity'] == 1

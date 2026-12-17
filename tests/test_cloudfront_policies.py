import copy
from datetime import datetime

import boto3
import pytest
from botocore.config import Config

from test_cloudfront import client, config, failure


@pytest.mark.parametrize('kind,name,settings', [
    ('origin_request', 'OriginRequestPolicy', {
        'HeadersConfig': {'HeaderBehavior': 'allExcept', 'Headers': {'Quantity': 1, 'Items': ['Host']}},
        'CookiesConfig': {'CookieBehavior': 'whitelist', 'Cookies': {'Quantity': 1, 'Items': ['session']}},
        'QueryStringsConfig': {'QueryStringBehavior': 'allExcept', 'QueryStrings': {'Quantity': 1, 'Items': ['debug']}},
    }),
    ('response_headers', 'ResponseHeadersPolicy', {
        'CustomHeadersConfig': {'Quantity': 1, 'Items': [{'Header': 'X-Application', 'Value': 'a & <b>', 'Override': True}]},
        'RemoveHeadersConfig': {'Quantity': 1, 'Items': [{'Header': 'X-Origin'}]},
        'ServerTimingHeadersConfig': {'Enabled': True, 'SamplingRate': 12.3456},
    }),
])
def test_custom_policy_lifecycle(emulator, kind, name, settings):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    create = getattr(api, 'create_' + kind + '_policy')
    read = getattr(api, 'get_' + kind + '_policy')
    read_config = getattr(api, 'get_' + kind + '_policy_config')
    update = getattr(api, 'update_' + kind + '_policy')
    delete = getattr(api, 'delete_' + kind + '_policy')
    listing = getattr(api, 'list_' + kind + '_policies')
    key = name + 'Config'
    original = dict(settings, Name='application', Comment='🦀' * 128)
    created = create(**{key: original})
    identifier = created[name]['Id']
    version = created['ETag']
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    assert created['Location'].endswith('/' + kind.replace('_', '-') + '-policy/' + identifier)
    assert isinstance(created[name]['LastModifiedTime'], datetime)
    assert created[name][key] == original
    assert read(Id=identifier)[name] == created[name]
    current = read_config(Id=identifier)
    assert current[key] == original and current['ETag'] == version
    regional = getattr(client(endpoint, region='eu-west-1'), 'get_' + kind + '_policy')
    assert regional(Id=identifier)[name] == created[name]
    foreign = client(endpoint, key='222222222222')
    failure('NoSuch' + name, getattr(foreign, 'get_' + kind + '_policy'), Id=identifier)
    assert getattr(foreign, 'list_' + kind + '_policies')(Type='custom')[name + 'List']['Quantity'] == 0
    failure(name + 'AlreadyExists', create, **{key: original})
    others = [create(**{key: dict(original, Name='application-' + str(n))}) for n in range(2)]
    rows = []
    marker = ''
    while True:
        page = listing(Type='custom', MaxItems='1', Marker=marker)[name + 'List']
        assert page['Quantity'] == 1 and page['MaxItems'] == 1
        rows.extend(page['Items'])
        marker = page.get('NextMarker')
        if not marker:
            break
    assert len(rows) == 3
    assert {row[name]['Id'] for row in rows} == {identifier, *(row[name]['Id'] for row in others)}
    assert all(row['Type'] == 'custom' for row in rows)
    failure('InvalidArgument', listing, Type='invalid')
    failure('InvalidArgument', listing, Type='custom', Marker='missing')

    invalid = dict(original, Comment='x' * 129)
    failure('InvalidArgument', create, **{key: dict(invalid, Name='invalid')})
    failure('InvalidArgument', update, Id=identifier, IfMatch=version, **{key: invalid})
    failure(name + 'AlreadyExists', update, Id=identifier, IfMatch=version,
            **{key: dict(original, Name='application-0')})
    failure('InvalidIfMatchVersion', update, Id=identifier, **{key: original})
    failure('InvalidIfMatchVersion', delete, Id=identifier)
    assert read(Id=identifier)['ETag'] == version
    assert read_config(Id=identifier)[key] == original

    revised = dict(original, Name='renamed', Comment='updated & persisted')
    updated = update(Id=identifier, IfMatch=version, **{key: revised})
    assert updated['ResponseMetadata']['HTTPStatusCode'] == 200
    assert updated['ETag'] != version and updated[name]['Id'] == identifier
    assert updated[name][key] == revised
    failure('InvalidIfMatchVersion', update, Id=identifier, IfMatch=version, **{key: original})
    failure('InvalidIfMatchVersion', delete, Id=identifier, IfMatch=version)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert read(Id=identifier)[name] == updated[name]
    assert read_config(Id=identifier)['ETag'] == updated['ETag']

    distribution_config = config()
    distribution_config['DefaultCacheBehavior'].pop('ForwardedValues')
    distribution_config['DefaultCacheBehavior']['CachePolicyId'] = '4135ea2d-6df8-44a3-9df3-4b5a84be39ad'
    distribution_config['DefaultCacheBehavior'][name + 'Id'] = identifier
    distribution = api.create_distribution(DistributionConfig=distribution_config)
    failure(name + 'InUse', delete, Id=identifier, IfMatch=updated['ETag'])
    distribution_config['DefaultCacheBehavior'].pop(name + 'Id')
    api.update_distribution(Id=distribution['Distribution']['Id'], IfMatch=distribution['ETag'],
                            DistributionConfig=distribution_config)
    assert delete(Id=identifier, IfMatch=updated['ETag'])['ResponseMetadata']['HTTPStatusCode'] == 204
    failure('NoSuch' + name, read, Id=identifier)
    failure('NoSuch' + name, read_config, Id=identifier)
    failure('NoSuch' + name, update, Id=identifier, IfMatch=updated['ETag'], **{key: revised})
    failure('NoSuch' + name, delete, Id=identifier, IfMatch=updated['ETag'])
    assert listing(Type='custom')[name + 'List']['Quantity'] == 2


@pytest.mark.parametrize('rate', [-0.1, 100.1, float('nan'), float('inf')])
def test_response_headers_policy_invalid_sampling_rate_preserves_policy(emulator, rate):
    _, endpoint, _ = emulator()
    api = boto3.client('cloudfront', endpoint_url=endpoint, region_name='us-east-1',
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(parameter_validation=False, retries={'max_attempts': 0}))
    settings = {'Name': 'timing', 'ServerTimingHeadersConfig': {'Enabled': True, 'SamplingRate': 100.0}}
    created = api.create_response_headers_policy(ResponseHeadersPolicyConfig=settings)
    identifier = created['ResponseHeadersPolicy']['Id']
    invalid = copy.deepcopy(settings)
    invalid['ServerTimingHeadersConfig']['SamplingRate'] = rate
    failure('InvalidArgument', api.create_response_headers_policy,
            ResponseHeadersPolicyConfig=dict(invalid, Name='invalid'))
    failure('InvalidArgument', api.update_response_headers_policy, Id=identifier, IfMatch=created['ETag'],
            ResponseHeadersPolicyConfig=invalid)
    current = api.get_response_headers_policy(Id=identifier)
    assert current['ETag'] == created['ETag']
    assert current['ResponseHeadersPolicy']['ResponseHeadersPolicyConfig'] == settings
    settings['ServerTimingHeadersConfig']['SamplingRate'] = 0.0
    updated = api.update_response_headers_policy(Id=identifier, IfMatch=created['ETag'],
                                                 ResponseHeadersPolicyConfig=settings)
    assert updated['ResponseHeadersPolicy']['ResponseHeadersPolicyConfig'] == settings

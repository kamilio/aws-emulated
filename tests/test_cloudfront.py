import concurrent.futures
import copy
import sqlite3

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, region='us-east-1', key='test'):
    return boto3.client('cloudfront', endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=key, aws_secret_access_key='test',
                        config=Config(retries={'max_attempts': 0}))


def config(reference='first', domain='127.0.0.1', port=8080):
    return {'CallerReference': reference, 'Comment': 'local & <persistent>', 'Enabled': True,
            'Origins': {'Quantity': 1, 'Items': [{'Id': 'app', 'DomainName': domain,
                'CustomOriginConfig': {'HTTPPort': port, 'HTTPSPort': 443,
                                      'OriginProtocolPolicy': 'http-only'}}]},
            'DefaultCacheBehavior': {'TargetOriginId': 'app', 'ViewerProtocolPolicy': 'allow-all',
                'ForwardedValues': {'QueryString': True, 'Cookies': {'Forward': 'all'}},
                'MinTTL': 0}}


def failure(code, call, **kwargs):
    with pytest.raises(ClientError) as caught:
        call(**kwargs)
    assert caught.value.response['Error']['Code'] == code, caught.value.response
    return caught.value.response


def test_distribution_lifecycle_tags_scope_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    created = api.create_distribution_with_tags(DistributionConfigWithTags={
        'DistributionConfig': config(), 'Tags': {'Items': [{'Key': 'environment', 'Value': 'local & 🦀'}]}})
    doc = created['Distribution']; identifier = doc['Id']; arn = doc['ARN']
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    assert doc['Status'] == 'Deployed' and doc['DomainName'] == identifier.lower() + '.cloudfront.net'
    assert doc['DistributionConfig']['Comment'] == 'local & <persistent>'
    assert api.get_distribution(Id=identifier)['ETag'] == created['ETag']
    assert client(endpoint, region='eu-west-1').get_distribution(Id=identifier)['Distribution'] == doc
    failure('NoSuchDistribution', client(endpoint, key='222222222222').get_distribution, Id=identifier)
    # CloudFront uses a global signing region. Explicitly choose a China signing region for partition isolation.
    china = client(endpoint, region='cn-north-1')
    china.meta.events.register('before-sign.cloudfront', lambda request, **kw: request.context.update(signing={'region': 'cn-north-1'}))
    failure('NoSuchDistribution', china.get_distribution, Id=identifier)
    tags = api.list_tags_for_resource(Resource=arn)['Tags']['Items']
    assert tags == [{'Key': 'environment', 'Value': 'local & 🦀'}]
    api.tag_resource(Resource=arn, Tags={'Items': [{'Key': 'new', 'Value': 'tag'}]})
    api.untag_resource(Resource=arn, TagKeys={'Items': ['environment']})
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'new', 'Value': 'tag'}]
    assert api.get_distribution(Id=identifier)['ETag'] == created['ETag']
    failure('DistributionNotDisabled', api.delete_distribution, Id=identifier, IfMatch=created['ETag'])
    failure('InvalidIfMatchVersion', api.update_distribution, Id=identifier, IfMatch='stale', DistributionConfig=config())
    current = api.get_distribution_config(Id=identifier)
    current['DistributionConfig']['Enabled'] = False
    updated = api.update_distribution(Id=identifier, IfMatch=current['ETag'], DistributionConfig=current['DistributionConfig'])
    assert updated['ETag'] != created['ETag']
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_distribution(Id=identifier)['Distribution'] == updated['Distribution']
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'new', 'Value': 'tag'}]
    failure('InvalidIfMatchVersion', api.delete_distribution, Id=identifier, IfMatch=created['ETag'])
    api.delete_distribution(Id=identifier, IfMatch=updated['ETag'])
    failure('NoSuchDistribution', api.get_distribution, Id=identifier)
    failure('NoSuchResource', api.list_tags_for_resource, Resource=arn)


def test_distribution_pagination_aliases_and_failed_update(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    initial = config(); initial['Aliases'] = {'Quantity': 1, 'Items': ['app.example.test']}
    first = api.create_distribution(DistributionConfig=initial)
    failure('DistributionAlreadyExists', api.create_distribution, DistributionConfig=config())
    conflict = config('another'); conflict['Aliases'] = {'Quantity': 1, 'Items': ['APP.EXAMPLE.TEST']}
    failure('CNAMEAlreadyExists', api.create_distribution, DistributionConfig=conflict)
    ids = [first['Distribution']['Id']]
    for n in range(4): ids.append(api.create_distribution(DistributionConfig=config(str(n)))['Distribution']['Id'])
    rows = [d for page in api.get_paginator('list_distributions').paginate(PaginationConfig={'PageSize': '2'}) for d in page['DistributionList'].get('Items', [])]
    assert [r['Id'] for r in rows] == sorted(ids)
    failure('InvalidArgument', api.list_distributions, Marker='unknown')
    for modify in [lambda c: c['Origins'].update(Quantity=2),
                   lambda c: c['DefaultCacheBehavior'].update(TargetOriginId='missing'),
                   lambda c: c.update(CallerReference='changed')]:
        changed = copy.deepcopy(initial); modify(changed)
        with pytest.raises(ClientError): api.update_distribution(Id=ids[0], IfMatch=first['ETag'], DistributionConfig=changed)
        assert api.get_distribution(Id=ids[0])['Distribution'] == first['Distribution']
        assert api.get_distribution(Id=ids[0])['ETag'] == first['ETag']


def test_invalidations_idempotency_pagination_restart_and_delete(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    dist = api.create_distribution(DistributionConfig=config()); identifier = dist['Distribution']['Id']
    batch = {'CallerReference': 'deploy-1', 'Paths': {'Quantity': 2, 'Items': ['/index.html', '/assets/*']}}
    first = api.create_invalidation(DistributionId=identifier, InvalidationBatch=batch)['Invalidation']
    assert first['Status'] == 'Completed'
    assert api.create_invalidation(DistributionId=identifier, InvalidationBatch=batch)['Invalidation'] == first
    changed = copy.deepcopy(batch); changed['Paths']['Items'][0] = '/other'
    failure('InvalidationBatchAlreadyExists', api.create_invalidation, DistributionId=identifier, InvalidationBatch=changed)
    second = api.create_invalidation(DistributionId=identifier, InvalidationBatch={**batch, 'CallerReference': 'deploy-2'})['Invalidation']
    rows = [r for page in api.get_paginator('list_invalidations').paginate(DistributionId=identifier, PaginationConfig={'PageSize': '1'}) for r in page['InvalidationList']['Items']]
    assert {r['Id'] for r in rows} == {first['Id'], second['Id']}
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_invalidation(DistributionId=identifier, Id=first['Id'])['Invalidation'] == first
    cfg = api.get_distribution_config(Id=identifier); cfg['DistributionConfig']['Enabled'] = False
    update = api.update_distribution(Id=identifier, IfMatch=cfg['ETag'], DistributionConfig=cfg['DistributionConfig'])
    api.delete_distribution(Id=identifier, IfMatch=update['ETag'])
    failure('NoSuchDistribution', api.get_invalidation, DistributionId=identifier, Id=first['Id'])


def test_distribution_concurrent_writers_and_transaction_rollback(emulator):
    _, endpoint, database = emulator(); api = client(endpoint)
    original = api.create_distribution(DistributionConfig=config()); identifier = original['Distribution']['Id']
    def update(comment):
        try:
            return api.update_distribution(Id=identifier, IfMatch=original['ETag'], DistributionConfig={**config(), 'Comment': comment})['ETag']
        except ClientError as e:
            assert e.response['Error']['Code'] == 'InvalidIfMatchVersion'
            return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(update, ['first writer', 'second writer']))
    assert len([r for r in results if r]) == 1
    current = api.get_distribution(Id=identifier)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER cloudfront_fail BEFORE UPDATE ON cloudfront_distributions BEGIN SELECT RAISE(ABORT,'injected write failure'); END")
    with pytest.raises(ClientError): api.update_distribution(Id=identifier, IfMatch=current['ETag'], DistributionConfig={**config(), 'Comment': 'must roll back'})
    assert api.get_distribution(Id=identifier)['Distribution'] == current['Distribution']
    assert api.get_distribution(Id=identifier)['ETag'] == current['ETag']


def test_distribution_rejects_malformed_xml_without_writes(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    for body in ['<DistributionConfig><CallerReference>x</CallerReference><CallerReference>y</CallerReference></DistributionConfig>',
                 '<DistributionConfig><Origins><Quantity>1</Quantity><Items><Wrong/></Items></Origins></DistributionConfig>',
                 '<DistributionConfig>' + '<x>' * 40 + '</x>' * 40 + '</DistributionConfig>']:
        response = requests.post(endpoint + '/2020-05-31/distribution', data=body, timeout=10)
        assert response.status_code == 400 and '<Code>InvalidArgument</Code>' in response.text
    assert api.list_distributions()['DistributionList']['Quantity'] == 0

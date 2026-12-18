"""Native first-generation Resolver on Outposts lifecycle and isolation."""
import pytest

from test_discovered_logs import services
from test_rds import client, error


OUTPOST = 'arn:aws:outposts:us-east-1:000000000000:outpost/op-0123456789abcdef0'


@pytest.mark.parametrize('split', [False, True])
def test_outpost_resolver_lifecycle_retry_tags_and_restart(emulator, services, split):
    def start():
        return services('route53resolver') if split else emulator()

    process, endpoint, _ = start()
    api = client(endpoint, 'route53resolver')
    request = dict(CreatorRequestId='outpost-retry', Name='branch',
                   PreferredInstanceType='m5.large', OutpostArn=OUTPOST,
                   Tags=[{'Key': 'Environment', 'Value': 'dev'}])
    doc = api.create_outpost_resolver(**request)['OutpostResolver']
    assert doc['Id']
    assert doc['Arn'] == f"arn:aws:route53resolver:us-east-1:000000000000:outpost-resolver/{doc['Id']}"
    assert doc['Name'] == request['Name']
    assert doc['CreatorRequestId'] == request['CreatorRequestId']
    assert doc['OutpostArn'] == OUTPOST
    assert doc['PreferredInstanceType'] == 'm5.large'
    assert doc['InstanceCount'] == 4
    assert doc['Status'] == 'OPERATIONAL'
    assert doc['CreationTime'] and doc['ModificationTime']
    assert 'Tags' not in doc
    assert api.get_outpost_resolver(Id=doc['Id'])['OutpostResolver'] == doc
    assert api.create_outpost_resolver(**request)['OutpostResolver'] == doc
    assert api.list_outpost_resolvers()['OutpostResolvers'] == [doc]
    assert api.list_tags_for_resource(ResourceArn=doc['Arn'])['Tags'] == request['Tags']
    api.tag_resource(ResourceArn=doc['Arn'], Tags=[
        {'Key': 'Environment', 'Value': 'production'}, {'Key': 'Owner', 'Value': 'dns'}])
    api.untag_resource(ResourceArn=doc['Arn'], TagKeys=['Environment'])
    updated = api.update_outpost_resolver(Id=doc['Id'], Name='renamed',
        InstanceCount=6, PreferredInstanceType='m5.xlarge')['OutpostResolver']
    assert updated['Name'] == 'renamed'
    assert updated['InstanceCount'] == 6
    assert updated['PreferredInstanceType'] == 'm5.xlarge'
    assert updated['Status'] == 'OPERATIONAL'
    for key in ['Id', 'Arn', 'OutpostArn', 'CreatorRequestId', 'CreationTime']:
        assert updated[key] == doc[key]
    assert updated['ModificationTime'] >= doc['ModificationTime']

    process.kill()
    process.wait(timeout=10)
    process, endpoint, _ = start()
    api = client(endpoint, 'route53resolver')
    assert api.get_outpost_resolver(Id=doc['Id'])['OutpostResolver'] == updated
    assert api.create_outpost_resolver(**request)['OutpostResolver']['Id'] == doc['Id']
    assert api.list_outpost_resolvers()['OutpostResolvers'] == [updated]
    assert api.list_tags_for_resource(ResourceArn=doc['Arn'])['Tags'] == [{'Key': 'Owner', 'Value': 'dns'}]
    reduced = api.update_outpost_resolver(Id=doc['Id'], InstanceCount=4)['OutpostResolver']
    assert reduced['InstanceCount'] == 4
    assert reduced['Name'] == updated['Name']
    assert reduced['PreferredInstanceType'] == updated['PreferredInstanceType']
    deleted = api.delete_outpost_resolver(Id=doc['Id'])['OutpostResolver']
    assert deleted['Id'] == doc['Id']
    assert api.list_outpost_resolvers()['OutpostResolvers'] == []
    error('ResourceNotFoundException', api.get_outpost_resolver, Id=doc['Id'])
    error('ResourceNotFoundException', api.update_outpost_resolver, Id=doc['Id'], Name='gone')
    error('ResourceNotFoundException', api.delete_outpost_resolver, Id=doc['Id'])
    error('ResourceNotFoundException', api.list_tags_for_resource, ResourceArn=doc['Arn'])
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _ = start()
    api = client(endpoint, 'route53resolver')
    assert api.list_outpost_resolvers()['OutpostResolvers'] == []
    error('ResourceNotFoundException', api.get_outpost_resolver, Id=doc['Id'])


@pytest.mark.parametrize('split', [False, True])
def test_outpost_resolver_filter_pagination_and_scope(emulator, services, split):
    def start():
        return services('route53resolver') if split else emulator()

    process, endpoint, _ = start()
    api = client(endpoint, 'route53resolver')
    docs = [api.create_outpost_resolver(CreatorRequestId=f'branch-{i}', Name=f'branch-{i}',
        InstanceCount=4 + i % 3, PreferredInstanceType='m5.large',
        OutpostArn=OUTPOST[:-1] + str(i))['OutpostResolver'] for i in range(5)]
    assert {row['Id'] for row in api.list_outpost_resolvers()['OutpostResolvers']} == {row['Id'] for row in docs}
    assert api.list_outpost_resolvers(OutpostArn=docs[2]['OutpostArn'])['OutpostResolvers'] == [docs[2]]
    assert api.list_outpost_resolvers(OutpostArn=OUTPOST[:-1] + 'f')['OutpostResolvers'] == []
    first = api.list_outpost_resolvers(MaxResults=2)
    assert len(first['OutpostResolvers']) == 2
    assert first['NextToken']
    for scope in [dict(account='111122223333'), dict(region='eu-west-1')]:
        other = client(endpoint, 'route53resolver', **scope)
        assert other.list_outpost_resolvers()['OutpostResolvers'] == []
        for operation in [other.get_outpost_resolver, other.delete_outpost_resolver]:
            error('ResourceNotFoundException', operation, Id=docs[0]['Id'])
        error('ResourceNotFoundException', other.update_outpost_resolver, Id=docs[0]['Id'], Name='foreign')
        error('ResourceNotFoundException', other.list_tags_for_resource, ResourceArn=docs[0]['Arn'])
        error('ResourceNotFoundException', other.tag_resource, ResourceArn=docs[0]['Arn'],
              Tags=[{'Key': 'Owner', 'Value': 'foreign'}])
        error('ValidationException', other.list_outpost_resolvers, NextToken=first['NextToken'])
        foreign_arn = OUTPOST.replace('us-east-1', scope.get('region', 'us-east-1')).replace(
            '000000000000', scope.get('account', '000000000000'))
        foreign = other.create_outpost_resolver(CreatorRequestId='branch-0', Name='foreign',
            PreferredInstanceType='m5.large', OutpostArn=foreign_arn)['OutpostResolver']
        assert other.list_outpost_resolvers()['OutpostResolvers'] == [foreign]
        error('ResourceNotFoundException', api.get_outpost_resolver, Id=foreign['Id'])
    error('ValidationException', api.list_outpost_resolvers, NextToken='invalid')
    error('ValidationException', api.list_outpost_resolvers,
          NextToken=first['NextToken'], OutpostArn=docs[0]['OutpostArn'])
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _ = start()
    api = client(endpoint, 'route53resolver')
    rows = first['OutpostResolvers']
    token = first['NextToken']
    seen = set()
    while token:
        assert token not in seen
        seen.add(token)
        page = api.list_outpost_resolvers(MaxResults=2, NextToken=token)
        assert 0 < len(page['OutpostResolvers']) <= 2
        rows += page['OutpostResolvers']
        token = page.get('NextToken')
    assert len(rows) == len(docs)
    assert {row['Id'] for row in rows} == {row['Id'] for row in docs}


@pytest.mark.parametrize('split', [False, True])
def test_outpost_resolver_invalid_input_is_atomic(emulator, services, split):
    _, endpoint, _ = services('route53resolver') if split else emulator()
    api = client(endpoint, 'route53resolver')
    request = dict(CreatorRequestId='validation', Name='branch',
                   PreferredInstanceType='m5.large', OutpostArn=OUTPOST)
    for invalid in [dict(InstanceCount=0), dict(InstanceCount=3), dict(InstanceCount=-1),
                    dict(PreferredInstanceType="c7i.large"), dict(PreferredInstanceType="m5.8xlarge"),
                    dict(OutpostArn='invalid'), dict(Name='x' * 256)]:
        error('ValidationException', api.create_outpost_resolver, **dict(request, **invalid))
        assert api.list_outpost_resolvers()['OutpostResolvers'] == []
    error('ServiceQuotaExceededException', api.create_outpost_resolver, InstanceCount=7, **request)
    doc = api.create_outpost_resolver(**request)['OutpostResolver']
    error('ServiceQuotaExceededException', api.update_outpost_resolver, Id=doc['Id'], InstanceCount=7)
    error('ValidationException', api.create_outpost_resolver, **dict(request, Name='other'))
    error('ValidationException', api.create_outpost_resolver, **dict(request, CreatorRequestId='duplicate'))
    for invalid in [dict(InstanceCount=0), dict(InstanceCount=3), dict(InstanceCount=-1),
                    dict(PreferredInstanceType="c7i.large"), dict(PreferredInstanceType="m5.8xlarge"),
                    dict(Name='x' * 256)]:
        error('ValidationException', api.update_outpost_resolver, Id=doc['Id'], **invalid)
        assert api.get_outpost_resolver(Id=doc['Id'])['OutpostResolver'] == doc
    error('ValidationException', api.list_outpost_resolvers, OutpostArn='invalid')
    error('ValidationException', api.list_outpost_resolvers, MaxResults=101)
    assert api.list_outpost_resolvers()['OutpostResolvers'] == [doc]

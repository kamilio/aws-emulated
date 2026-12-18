import copy
import sqlite3

from test_cloudfront import client, config, failure


def tenant(api, distribution, name):
    return api.create_distribution_tenant(
        DistributionId=distribution, Name=name,
        Domains=[{'Domain': f'{name}.example.test'}], Enabled=True,
    )['DistributionTenant']['Id']


def test_tenant_invalidations_idempotency_pagination_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    cfg = config('tenant-invalidations')
    cfg['ConnectionMode'] = 'tenant-only'
    distribution = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    first_tenant = tenant(api, distribution, 'first-invalidation')
    second_tenant = tenant(api, distribution, 'second-invalidation')
    batch = {'CallerReference': 'deploy-1', 'Paths': {'Quantity': 2, 'Items': ['/index.html', '/assets/*']}}
    response = api.create_invalidation_for_distribution_tenant(Id=first_tenant, InvalidationBatch=batch)
    first = response['Invalidation']
    assert response['ResponseMetadata']['HTTPStatusCode'] == 201
    assert response['Location'].endswith(f'/distribution-tenant/{first_tenant}/invalidation/{first["Id"]}')
    assert first['Status'] == 'Completed'
    assert first['InvalidationBatch'] == batch
    assert api.create_invalidation_for_distribution_tenant(Id=first_tenant, InvalidationBatch=batch)['Invalidation'] == first
    changed = copy.deepcopy(batch)
    changed['Paths']['Items'][0] = '/changed'
    failure('InvalidationBatchAlreadyExists', api.create_invalidation_for_distribution_tenant,
            Id=first_tenant, InvalidationBatch=changed)
    second = api.create_invalidation_for_distribution_tenant(
        Id=first_tenant, InvalidationBatch={**batch, 'CallerReference': 'deploy-2'})['Invalidation']
    page = api.list_invalidations_for_distribution_tenant(Id=first_tenant, MaxItems=1)['InvalidationList']
    assert page['Quantity'] == 1 and page['IsTruncated']
    last = api.list_invalidations_for_distribution_tenant(
        Id=first_tenant, MaxItems=1, Marker=page['NextMarker'])['InvalidationList']
    assert not last['IsTruncated']
    assert {row['Id'] for row in page['Items'] + last['Items']} == {first['Id'], second['Id']}
    assert api.list_invalidations_for_distribution_tenant(Id=second_tenant)['InvalidationList']['Quantity'] == 0
    assert api.list_invalidations(DistributionId=distribution)['InvalidationList']['Quantity'] == 0
    failure('NoSuchInvalidation', api.get_invalidation_for_distribution_tenant,
            DistributionTenantId=second_tenant, Id=first['Id'])
    failure('EntityNotFound', client(endpoint, key='222222222222').list_invalidations_for_distribution_tenant,
            Id=first_tenant)
    china = client(endpoint, region='cn-north-1')
    china.meta.events.register('before-sign.cloudfront', lambda request, **kw: request.context.update(signing={'region': 'cn-north-1'}))
    failure('EntityNotFound', china.list_invalidations_for_distribution_tenant, Id=first_tenant)
    independent = api.create_invalidation_for_distribution_tenant(Id=second_tenant, InvalidationBatch=changed)['Invalidation']
    assert independent['Id'] != first['Id']
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_invalidation_for_distribution_tenant(DistributionTenantId=first_tenant, Id=first['Id'])['Invalidation'] == first


def test_tenant_invalidations_validation_and_cleanup(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint)
    cfg = config('tenant-invalidations-validation')
    cfg['ConnectionMode'] = 'tenant-only'
    distribution = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
    identifier = tenant(api, distribution, 'validation-invalidation')
    batch = {'CallerReference': 'deploy', 'Paths': {'Quantity': 1, 'Items': ['/*']}}
    failure('EntityNotFound', api.create_invalidation_for_distribution_tenant,
            Id='missing', InvalidationBatch=batch)
    failure('EntityNotFound', api.get_invalidation_for_distribution_tenant,
            DistributionTenantId='missing', Id='missing')
    failure('NoSuchInvalidation', api.get_invalidation_for_distribution_tenant,
            DistributionTenantId=identifier, Id='missing')
    for code, paths in [('InconsistentQuantities', {'Quantity': 2, 'Items': ['/*']}),
                        ('InvalidArgument', {'Quantity': 1, 'Items': ['relative']}),
                        ('InvalidArgument', {'Quantity': 0})]:
        failure(code, api.create_invalidation_for_distribution_tenant,
                Id=identifier, InvalidationBatch={**batch, 'Paths': paths})
    failure('InvalidArgument', api.list_invalidations_for_distribution_tenant, Id=identifier, Marker='missing')
    failure('InvalidArgument', api.list_invalidations_for_distribution_tenant, Id=identifier, MaxItems=0)
    assert api.list_invalidations_for_distribution_tenant(Id=identifier)['InvalidationList']['Quantity'] == 0
    invalidation = api.create_invalidation_for_distribution_tenant(Id=identifier, InvalidationBatch=batch)['Invalidation']
    current = api.get_distribution_tenant(Identifier=identifier)
    updated = api.update_distribution_tenant(Id=identifier, IfMatch=current['ETag'], Enabled=False)
    api.delete_distribution_tenant(Id=identifier, IfMatch=updated['ETag'])
    failure('EntityNotFound', api.get_invalidation_for_distribution_tenant,
            DistributionTenantId=identifier, Id=invalidation['Id'])
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cloudfront_invalidations WHERE distribution=?', (identifier,)).fetchone()[0] == 0

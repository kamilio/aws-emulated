"""Distribution tenants route exact viewer hosts to local HTTP origins."""
import requests

from test_cloudfront import client, config
from test_cloudfront_deployment import update
from test_cloudfront_failover import backend


def tenant(api, distribution, name, domain, group):
    return api.create_distribution_tenant(
        DistributionId=distribution, Name=name, Domains=[{'Domain': domain}],
        ConnectionGroupId=group, Enabled=True)


def get(endpoint, host, path='/asset'):
    return requests.get(endpoint + path, headers={'Host': host}, timeout=10)


def test_tenant_origin_delivery_disabled_resources_and_restart(emulator):
    with backend('tenant-origin') as origin:
        process, endpoint, _ = emulator()
        api = client(endpoint)
        cfg = config(port=origin[0])
        cfg['ConnectionMode'] = 'tenant-only'
        distribution = api.create_distribution(DistributionConfig=cfg)['Distribution']
        group = api.create_connection_group(Name='tenant-group')['ConnectionGroup']
        created = tenant(api, distribution['Id'], 'first', 'tenant.example.test', group['Id'])
        identifier = created['DistributionTenant']['Id']
        response = get(endpoint, 'TENANT.EXAMPLE.TEST.:80', '/asset?key=value')
        assert response.status_code == 200 and response.text == 'tenant-origin/asset?key=value'
        assert origin[2][-1][1] == '/asset?key=value'
        assert get(endpoint, 'sub.tenant.example.test').status_code != 200
        assert get(endpoint, distribution['DomainName']).status_code == 403
        assert requests.get(endpoint + '/_cloudfront/' + distribution['Id'] + '/asset', timeout=10).status_code == 403
        assert len(origin[2]) == 1
        disabled = api.update_distribution_tenant(Id=identifier, IfMatch=created['ETag'], Enabled=False)
        assert get(endpoint, 'tenant.example.test').status_code == 403
        api.update_distribution_tenant(Id=identifier, IfMatch=disabled['ETag'], Enabled=True)
        current = api.get_connection_group(Identifier=group['Id'])
        disabled_group = api.update_connection_group(Id=group['Id'], IfMatch=current['ETag'], Enabled=False)
        assert get(endpoint, 'tenant.example.test').status_code == 403
        api.update_connection_group(Id=group['Id'], IfMatch=disabled_group['ETag'], Enabled=True)
        update(api, distribution['Id'], Enabled=False)
        assert get(endpoint, 'tenant.example.test').status_code == 403
        assert len(origin[2]) == 1
        update(api, distribution['Id'], Enabled=True)
        process.kill(); process.wait(timeout=10); emulator()
        assert get(endpoint, 'tenant.example.test').text == 'tenant-origin/asset'
        assert len(origin[2]) == 2


def test_tenant_origin_responses_are_isolated(emulator):
    with backend('first') as first, backend('second') as second:
        _, endpoint, _ = emulator()
        api = client(endpoint)
        group = api.create_connection_group(Name='shared-group')['ConnectionGroup']['Id']
        cfg = config(port=first[0])
        cfg['ConnectionMode'] = 'tenant-only'
        cfg['DefaultCacheBehavior'].update(DefaultTTL=300, MaxTTL=300)
        distribution = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        first[1]['*'] = {'headers': {'Cache-Control': 'max-age=300'}}
        second[1]['*'] = {'headers': {'Cache-Control': 'max-age=300'}}
        a = tenant(api, distribution, 'first', 'first.example.test', group)
        tenant(api, distribution, 'second', 'second.example.test', group)
        # The same path and origin still have separate cache entries per tenant.
        assert get(endpoint, 'first.example.test').text == 'first/asset'
        first[1]['*']['body'] = b'updated'
        assert get(endpoint, 'second.example.test').text == 'updated'
        response = get(endpoint, 'first.example.test')
        assert response.text == 'first/asset'
        assert response.headers['X-Cache'] == 'Hit from cloudfront'
        assert len(first[2]) == 2
        first[1]['*']['body'] = b'invalidated'
        api.create_invalidation_for_distribution_tenant(
            Id=a['DistributionTenant']['Id'], InvalidationBatch={
                'CallerReference': 'tenant-asset', 'Paths': {'Quantity': 1, 'Items': ['/asset']}})
        response = get(endpoint, 'first.example.test')
        assert response.text == 'invalidated'
        assert response.headers['X-Cache'] == 'Miss from cloudfront'
        response = get(endpoint, 'second.example.test')
        assert response.text == 'updated'
        assert response.headers['X-Cache'] == 'Hit from cloudfront'
        assert len(first[2]) == 3
        first[1]['*']['body'] = b'distribution-invalidated'
        api.create_invalidation(DistributionId=distribution, InvalidationBatch={
            'CallerReference': 'all-tenants', 'Paths': {'Quantity': 1, 'Items': ['/*']}})
        for host in ['first.example.test', 'second.example.test']:
            response = get(endpoint, host)
            assert response.text == 'distribution-invalidated'
            assert response.headers['X-Cache'] == 'Miss from cloudfront'
        assert len(first[2]) == 5
        cfg = config(reference='second', port=second[0])
        cfg['ConnectionMode'] = 'tenant-only'
        cfg['DefaultCacheBehavior'].update(DefaultTTL=300, MaxTTL=300)
        other = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        api.update_distribution_tenant(Id=a['DistributionTenant']['Id'], IfMatch=a['ETag'], DistributionId=other)
        for index in range(3):
            response = get(endpoint, 'first.example.test')
            assert response.text == 'second/asset'
            assert response.headers['X-Cache'] == ('Miss from cloudfront' if index == 0 else 'Hit from cloudfront')
            assert get(endpoint, 'second.example.test').text == 'distribution-invalidated'
        assert len(first[2]) == 5 and len(second[2]) == 1

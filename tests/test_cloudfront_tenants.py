import concurrent.futures

from botocore.exceptions import ClientError

from test_cloudfront import client, config, failure


def test_tenant_lifecycle_tags_domains_scope_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    distribution = api.create_distribution(DistributionConfig={**config(), 'ConnectionMode': 'tenant-only'})['Distribution']
    created = api.create_distribution_tenant(
        DistributionId=distribution['Id'], Name='shop', Domains=[{'Domain': 'shop.example.test'}],
        Enabled=True, Tags={'Items': [{'Key': 'environment', 'Value': 'local & 🦀'}]})
    tenant = created['DistributionTenant']; identifier = tenant['Id']; arn = tenant['Arn']
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    assert tenant['Name'] == 'shop' and tenant['DistributionId'] == distribution['Id']
    assert tenant['Enabled'] is True and tenant['Status'] == 'Deployed'
    assert [d['Domain'] for d in tenant['Domains']] == ['shop.example.test']
    for lookup in [identifier, arn, 'shop']:
        result = api.get_distribution_tenant(Identifier=lookup)
        assert result['DistributionTenant'] == tenant and result['ETag'] == created['ETag']
    by_domain = api.get_distribution_tenant_by_domain(Domain='shop.example.test')
    assert by_domain['DistributionTenant'] == tenant and by_domain['ETag'] == created['ETag']
    assert client(endpoint, region='eu-west-1').get_distribution_tenant(Identifier=identifier)['DistributionTenant'] == tenant
    other = client(endpoint, key='222222222222')
    failure('EntityNotFound', other.get_distribution_tenant, Identifier=identifier)
    failure('EntityNotFound', other.get_distribution_tenant_by_domain, Domain='shop.example.test')
    assert other.list_distribution_tenants().get('DistributionTenantList', []) == []
    failure('EntityNotFound', other.create_distribution_tenant,
            DistributionId=distribution['Id'], Name='other', Domains=[{'Domain': 'other.example.test'}])
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'environment', 'Value': 'local & 🦀'}]
    api.tag_resource(Resource=arn, Tags={'Items': [{'Key': 'new', 'Value': 'tag'}]})
    api.untag_resource(Resource=arn, TagKeys={'Items': ['environment']})
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'new', 'Value': 'tag'}]
    assert api.get_distribution_tenant(Identifier=identifier)['ETag'] == created['ETag']
    failure('ResourceNotDisabled', api.delete_distribution_tenant, Id=identifier, IfMatch=created['ETag'])
    failure('InvalidIfMatchVersion', api.update_distribution_tenant, Id=identifier, IfMatch='stale', Enabled=False)
    changed = api.update_distribution_tenant(Id=identifier, IfMatch=created['ETag'],
        Domains=[{'Domain': 'renamed.example.test'}], Enabled=False)
    assert changed['ETag'] != created['ETag']
    assert changed['DistributionTenant']['Enabled'] is False
    failure('EntityNotFound', api.get_distribution_tenant_by_domain, Domain='shop.example.test')
    assert api.get_distribution_tenant_by_domain(Domain='renamed.example.test')['ETag'] == changed['ETag']
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_distribution_tenant(Identifier=identifier)['DistributionTenant'] == changed['DistributionTenant']
    assert api.get_distribution_tenant_by_domain(Domain='renamed.example.test')['ETag'] == changed['ETag']
    assert api.list_tags_for_resource(Resource=arn)['Tags']['Items'] == [{'Key': 'new', 'Value': 'tag'}]
    failure('InvalidIfMatchVersion', api.delete_distribution_tenant, Id=identifier, IfMatch=created['ETag'])
    api.delete_distribution_tenant(Id=identifier, IfMatch=changed['ETag'])
    failure('EntityNotFound', api.get_distribution_tenant, Identifier=identifier)
    failure('EntityNotFound', api.get_distribution_tenant_by_domain, Domain='renamed.example.test')
    failure('NoSuchResource', api.list_tags_for_resource, Resource=arn)


def test_tenant_filters_pagination_reassociation_and_default_group(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    distributions = [api.create_distribution(DistributionConfig={**config(str(i)), 'ConnectionMode': 'tenant-only'})['Distribution']['Id'] for i in range(2)]
    group = api.create_connection_group(Name='explicit')['ConnectionGroup']['Id']
    tenants = []
    for i in range(5):
        arguments = {'ConnectionGroupId': group} if i < 3 else {}
        tenants.append(api.create_distribution_tenant(DistributionId=distributions[i % 2],
            Name='tenant-' + str(i), Domains=[{'Domain': f'tenant-{i}.example.test'}], Enabled=True,
            **arguments))
    default_id = tenants[3]['DistributionTenant']['ConnectionGroupId']
    assert tenants[4]['DistributionTenant']['ConnectionGroupId'] == default_id
    default = api.get_connection_group(Identifier=default_id)['ConnectionGroup']
    assert default['IsDefault'] is True and default['Enabled'] is True
    for association in [{}, {'DistributionId': distributions[0]}, {'ConnectionGroupId': group},
                        {'DistributionId': distributions[0], 'ConnectionGroupId': group}]:
        rows = []; marker = None
        while True:
            args = {'Marker': marker} if marker else {}
            page = api.list_distribution_tenants(AssociationFilter=association, MaxItems=1, **args)
            rows.extend(page.get('DistributionTenantList', []))
            next_marker = page.get('NextMarker')
            if not next_marker: break
            assert next_marker != marker
            marker = next_marker
        expected = [t for t in tenants if all(t['DistributionTenant'][k] == v for k, v in association.items())]
        assert [r['Id'] for r in rows] == sorted(t['DistributionTenant']['Id'] for t in expected)
        assert {r['Id']: r['ETag'] for r in rows} == {t['DistributionTenant']['Id']: t['ETag'] for t in expected}
    failure('InvalidArgument', api.list_distribution_tenants, Marker='unknown')
    moved = tenants[0]
    updated = api.update_distribution_tenant(Id=moved['DistributionTenant']['Id'], IfMatch=moved['ETag'],
        DistributionId=distributions[1], ConnectionGroupId=default_id)
    assert updated['DistributionTenant']['DistributionId'] == distributions[1]
    assert updated['DistributionTenant']['ConnectionGroupId'] == default_id
    assert moved['DistributionTenant']['Id'] not in [t['Id'] for t in api.list_distribution_tenants(
        AssociationFilter={'ConnectionGroupId': group}).get('DistributionTenantList', [])]


def test_tenant_dependencies_and_failed_writes(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    cfg = {**config(), 'ConnectionMode': 'tenant-only'}
    dist = api.create_distribution(DistributionConfig=cfg)
    group = api.create_connection_group(Name='attached', Enabled=True)
    group_id = group['ConnectionGroup']['Id']; dist_id = dist['Distribution']['Id']
    created = api.create_distribution_tenant(DistributionId=dist_id, Name='original',
        Domains=[{'Domain': 'original.example.test'}], ConnectionGroupId=group_id, Enabled=True)
    tenant_id = created['DistributionTenant']['Id']
    failure('EntityAlreadyExists', api.create_distribution_tenant, DistributionId=dist_id,
            Name='original', Domains=[{'Domain': 'different.example.test'}])
    failure('CNAMEAlreadyExists', api.create_distribution_tenant, DistributionId=dist_id,
            Name='duplicate-domain', Domains=[{'Domain': 'ORIGINAL.EXAMPLE.TEST'}])
    failure('EntityNotFound', api.create_distribution_tenant, DistributionId='missing',
            Name='missing-dist', Domains=[{'Domain': 'missing.example.test'}])
    failure('EntityNotFound', api.create_distribution_tenant, DistributionId=dist_id,
            Name='missing-group', Domains=[{'Domain': 'missing.example.test'}], ConnectionGroupId='missing')
    direct = api.create_distribution(DistributionConfig=config('direct'))['Distribution']['Id']
    failure('InvalidAssociation', api.create_distribution_tenant, DistributionId=direct,
            Name='direct', Domains=[{'Domain': 'direct.example.test'}])
    for arguments in [{'DistributionId': 'missing'}, {'ConnectionGroupId': 'missing'}]:
        failure('EntityNotFound', api.update_distribution_tenant, Id=tenant_id, IfMatch=created['ETag'], **arguments)
        assert api.get_distribution_tenant(Identifier=tenant_id)['ETag'] == created['ETag']
    disabled_dist = api.update_distribution(Id=dist_id, IfMatch=dist['ETag'], DistributionConfig={**cfg, 'Enabled': False})
    failure('ResourceInUse', api.delete_distribution, Id=dist_id, IfMatch=disabled_dist['ETag'])
    disabled_group = api.update_connection_group(Id=group_id, IfMatch=group['ETag'], Enabled=False)
    failure('CannotDeleteEntityWhileInUse', api.delete_connection_group, Id=group_id, IfMatch=disabled_group['ETag'])
    disabled = api.update_distribution_tenant(Id=tenant_id, IfMatch=created['ETag'], Enabled=False)
    api.delete_distribution_tenant(Id=tenant_id, IfMatch=disabled['ETag'])
    api.delete_connection_group(Id=group_id, IfMatch=disabled_group['ETag'])
    api.delete_distribution(Id=dist_id, IfMatch=disabled_dist['ETag'])
    assert api.list_distribution_tenants().get('DistributionTenantList', []) == []


def test_tenant_concurrent_writers_and_domain_claims(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    dist_id = api.create_distribution(DistributionConfig={**config(), 'ConnectionMode': 'tenant-only'})['Distribution']['Id']
    created = api.create_distribution_tenant(DistributionId=dist_id, Name='writers',
        Domains=[{'Domain': 'initial.example.test'}], Enabled=True)
    tenant_id = created['DistributionTenant']['Id']
    def update(domain):
        try:
            return api.update_distribution_tenant(Id=tenant_id, IfMatch=created['ETag'], Domains=[{'Domain': domain}])
        except ClientError as error:
            assert error.response['Error']['Code'] == 'InvalidIfMatchVersion'
            return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(update, ['writer-one.example.test', 'writer-two.example.test']))
    winners = [r for r in results if r]
    assert len(winners) == 1
    assert api.get_distribution_tenant(Identifier=tenant_id)['DistributionTenant'] == winners[0]['DistributionTenant']
    failure('EntityNotFound', api.get_distribution_tenant_by_domain, Domain='initial.example.test')
    def claim(name):
        try:
            return api.create_distribution_tenant(DistributionId=dist_id, Name=name,
                Domains=[{'Domain': 'contested.example.test'}], Enabled=True)
        except ClientError as error:
            assert error.response['Error']['Code'] == 'CNAMEAlreadyExists'
            return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, ['claim-one', 'claim-two']))
    winners = [r for r in results if r]
    assert len(winners) == 1
    assert api.get_distribution_tenant_by_domain(Domain='contested.example.test')['DistributionTenant'] == winners[0]['DistributionTenant']
    assert len(api.list_distribution_tenants()['DistributionTenantList']) == 2


def test_tenant_domain_update_is_atomic_and_releases_names(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    dist = api.create_distribution(DistributionConfig=dict(config(), ConnectionMode='tenant-only'))
    parent = dist['Distribution']['Id']
    first, second = [api.create_distribution_tenant(DistributionId=parent, Name=name,
                     Domains=[{'Domain': name + '.example.test'}], Enabled=False)
                     for name in ['first', 'second']]
    key = dict(Id=first['DistributionTenant']['Id'], IfMatch=first['ETag'])
    claim = {'Domain': 'unclaimed.example.test'}
    failure('CNAMEAlreadyExists', api.update_distribution_tenant, **key,
            Domains=[claim, {'Domain': 'SECOND.example.test'}])
    assert api.get_distribution_tenant_by_domain(Domain='first.example.test')['ETag'] == key['IfMatch']
    assert api.get_distribution_tenant_by_domain(Domain='second.example.test')['ETag'] == second['ETag']
    failure('EntityNotFound', api.get_distribution_tenant_by_domain, **claim)
    for domains in [[], [claim, claim], [{'Domain': f'd{i}.example.test'} for i in range(6)]]:
        failure('InvalidArgument', api.update_distribution_tenant, **key, Domains=domains)
    failure('ResourceInUse', api.update_distribution, Id=parent, IfMatch=dist['ETag'],
            DistributionConfig=dict(config(), ConnectionMode='direct'))
    api.delete_distribution_tenant(**key)
    updated = api.update_distribution_tenant(Id=second['DistributionTenant']['Id'], IfMatch=second['ETag'],
                                              Domains=[{'Domain': 'first.example.test'}, claim])
    assert api.get_distribution_tenant_by_domain(**claim)['ETag'] == updated['ETag']

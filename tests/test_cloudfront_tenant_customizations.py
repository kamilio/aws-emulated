from test_cloudfront import client, config, failure


CERTIFICATE = 'arn:aws:acm:us-east-1:000000000000:certificate/11111111-1111-1111-1111-111111111111'
WEB_ACL = 'arn:aws:wafv2:us-east-1:000000000000:global/webacl/local/11111111-1111-1111-1111-111111111111'


def test_tenant_customizations_persist_replace_clear_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    distribution = api.create_distribution(DistributionConfig={**config(), 'ConnectionMode': 'tenant-only'})['Distribution']['Id']
    customizations = {
        'Certificate': {'Arn': CERTIFICATE},
        'WebAcl': {'Action': 'override', 'Arn': WEB_ACL},
        'GeoRestrictions': {'RestrictionType': 'whitelist', 'Locations': ['US', 'PL']},
    }
    created = api.create_distribution_tenant(DistributionId=distribution, Name='customized',
        Domains=[{'Domain': 'customized.example.test'}], Customizations=customizations)
    tenant = created['DistributionTenant']
    assert tenant['Customizations'] == customizations
    for identifier in [tenant['Id'], tenant['Arn'], tenant['Name']]:
        assert api.get_distribution_tenant(Identifier=identifier)['DistributionTenant'] == tenant
    assert api.get_distribution_tenant_by_domain(Domain='customized.example.test')['DistributionTenant'] == tenant
    assert api.list_distribution_tenants()['DistributionTenantList'][0]['Customizations'] == customizations
    preserved = api.update_distribution_tenant(Id=tenant['Id'], IfMatch=created['ETag'], Enabled=False)
    assert preserved['DistributionTenant']['Customizations'] == customizations
    process.kill()
    process.wait(timeout=10)
    emulator()
    current = api.get_distribution_tenant(Identifier=tenant['Id'])
    assert current['DistributionTenant'] == preserved['DistributionTenant']
    assert current['ETag'] == preserved['ETag']
    replacement = {'WebAcl': {'Action': 'disable'}, 'GeoRestrictions': {'RestrictionType': 'none'}}
    updated = api.update_distribution_tenant(Id=tenant['Id'], IfMatch=current['ETag'], Customizations=replacement)
    assert updated['DistributionTenant']['Customizations'] == replacement
    assert updated['ETag'] != current['ETag']
    for arguments in [{'CertificateArn': CERTIFICATE}, {'WebACLArn': WEB_ACL}]:
        assert api.list_distribution_tenants_by_customization(**arguments).get('DistributionTenantList', []) == []
    cleared = api.update_distribution_tenant(Id=tenant['Id'], IfMatch=updated['ETag'], Customizations={})
    assert cleared['DistributionTenant'].get('Customizations', {}) == {}
    assert api.get_distribution_tenant(Identifier=tenant['Id'])['DistributionTenant'] == cleared['DistributionTenant']


def test_tenant_customization_validation_and_failed_writes_are_atomic(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    distribution = api.create_distribution(DistributionConfig={**config(), 'ConnectionMode': 'tenant-only'})['Distribution']['Id']
    created = api.create_distribution_tenant(DistributionId=distribution, Name='original',
        Domains=[{'Domain': 'original.example.test'}], Customizations={'Certificate': {'Arn': CERTIFICATE}})
    tenant = created['DistributionTenant']
    invalid = [
        {'WebAcl': {'Action': 'inherit'}},
        {'WebAcl': {'Action': 'override'}},
        {'WebAcl': {'Action': 'override', 'Arn': ''}},
        {'Certificate': {'Arn': ''}},
        {'Certificate': {'Arn': WEB_ACL}},
        {'WebAcl': {'Action': 'override', 'Arn': CERTIFICATE}},
        {'GeoRestrictions': {'RestrictionType': 'invalid'}},
        {'GeoRestrictions': {'RestrictionType': 'whitelist'}},
        {'GeoRestrictions': {'RestrictionType': 'blacklist', 'Locations': []}},
        {'GeoRestrictions': {'RestrictionType': 'none', 'Locations': ['US']}},
        {'GeoRestrictions': {'RestrictionType': 'whitelist', 'Locations': ['USA']}},
    ]
    for customizations in invalid:
        failure('InvalidArgument', api.create_distribution_tenant, DistributionId=distribution,
            Name='failed', Domains=[{'Domain': 'failed.example.test'}], Customizations=customizations)
        failure('EntityNotFound', api.get_distribution_tenant, Identifier='failed')
        failure('EntityNotFound', api.get_distribution_tenant_by_domain, Domain='failed.example.test')
        failure('InvalidArgument', api.update_distribution_tenant, Id=tenant['Id'], IfMatch=created['ETag'],
            Domains=[{'Domain': 'changed.example.test'}], Enabled=False, Customizations=customizations)
        current = api.get_distribution_tenant(Identifier=tenant['Id'])
        assert current['DistributionTenant'] == tenant and current['ETag'] == created['ETag']
        assert api.get_distribution_tenant_by_domain(Domain='original.example.test')['DistributionTenant'] == tenant
        failure('EntityNotFound', api.get_distribution_tenant_by_domain, Domain='changed.example.test')
    failure('InvalidIfMatchVersion', api.update_distribution_tenant, Id=tenant['Id'], IfMatch='stale',
        Customizations={'WebAcl': {'Action': 'disable'}})
    assert api.get_distribution_tenant(Identifier=tenant['Id'])['DistributionTenant'] == tenant
    assert len(api.list_distribution_tenants()['DistributionTenantList']) == 1
    accepted = api.create_distribution_tenant(DistributionId=distribution, Name='failed',
        Domains=[{'Domain': 'failed.example.test'}],
        Customizations={'GeoRestrictions': {'RestrictionType': 'blacklist', 'Locations': ['PL']}})
    assert accepted['DistributionTenant']['Customizations']['GeoRestrictions']['Locations'] == ['PL']


def test_list_tenants_by_customization_filters_pagination_and_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    distribution = api.create_distribution(DistributionConfig={**config(), 'ConnectionMode': 'tenant-only'})['Distribution']['Id']
    customizations = [
        {'Certificate': {'Arn': CERTIFICATE}, 'WebAcl': {'Action': 'override', 'Arn': WEB_ACL}},
        {'Certificate': {'Arn': CERTIFICATE}},
        {'WebAcl': {'Action': 'override', 'Arn': WEB_ACL}},
        {'Certificate': {'Arn': CERTIFICATE}, 'WebAcl': {'Action': 'override', 'Arn': WEB_ACL}},
        {'WebAcl': {'Action': 'disable'}},
        {},
    ]
    tenants = [api.create_distribution_tenant(DistributionId=distribution, Name=f'custom-{index}',
        Domains=[{'Domain': f'custom-{index}.example.test'}], Customizations=value)
        for index, value in enumerate(customizations)]
    for arguments, indexes in [({'CertificateArn': CERTIFICATE}, [0, 1, 3]), ({'WebACLArn': WEB_ACL}, [0, 2, 3])]:
        rows = []
        marker = None
        while True:
            page = api.list_distribution_tenants_by_customization(**arguments, MaxItems=1,
                **({'Marker': marker} if marker else {}))
            rows.extend(page.get('DistributionTenantList', []))
            next_marker = page.get('NextMarker')
            if not next_marker:
                break
            assert next_marker != marker
            marker = next_marker
        expected = {tenants[index]['DistributionTenant']['Id']: tenants[index] for index in indexes}
        assert [row['Id'] for row in rows] == sorted(expected)
        for row in rows:
            assert row['Customizations'] == expected[row['Id']]['DistributionTenant']['Customizations']
            assert row['ETag'] == expected[row['Id']]['ETag']
        assert client(endpoint, key='222222222222').list_distribution_tenants_by_customization(**arguments).get('DistributionTenantList', []) == []
        failure('InvalidArgument', api.list_distribution_tenants_by_customization, **arguments, Marker='missing')
        failure('InvalidArgument', api.list_distribution_tenants_by_customization, **arguments, MaxItems=0)
    assert api.list_distribution_tenants_by_customization(CertificateArn=CERTIFICATE.replace('11111111', '22222222')).get('DistributionTenantList', []) == []
    failure('InvalidArgument', api.list_distribution_tenants_by_customization)
    failure('InvalidArgument', api.list_distribution_tenants_by_customization, CertificateArn=CERTIFICATE, WebACLArn=WEB_ACL)
    failure('InvalidArgument', api.list_distribution_tenants_by_customization, CertificateArn='')
    failure('InvalidArgument', api.list_distribution_tenants_by_customization, WebACLArn=CERTIFICATE)


def test_unsupported_tenant_viewer_rules_stop_before_origin(emulator):
    from test_cloudfront_failover import backend
    from test_cloudfront_tenant_routing import get

    with backend('tenant') as origin:
        _, endpoint, _ = emulator()
        api = client(endpoint)
        cfg = dict(config(port=origin[0]), ConnectionMode='tenant-only')
        distribution = api.create_distribution(DistributionConfig=cfg)['Distribution']['Id']
        domain = 'viewer.example.test'
        tenant = api.create_distribution_tenant(DistributionId=distribution, Name='viewer',
            Domains=[{'Domain': domain}], Enabled=True,
            Customizations={'GeoRestrictions': {'RestrictionType': 'whitelist', 'Locations': ['PL']}})
        identifier = tenant['DistributionTenant']['Id']
        assert get(endpoint, domain).status_code == 403
        changed = api.update_distribution_tenant(Id=identifier, IfMatch=tenant['ETag'],
            Customizations={'WebAcl': {'Action': 'override', 'Arn': WEB_ACL}})
        assert get(endpoint, domain).status_code == 501
        assert not origin[2]
        api.update_distribution_tenant(Id=identifier, IfMatch=changed['ETag'], Customizations={})
        assert get(endpoint, domain).content == b'tenant/asset'

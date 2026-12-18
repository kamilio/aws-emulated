"""https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/hosted-zones-change-guardrails.html"""

import pytest
from botocore.exceptions import ClientError

from test_launch_templates import error
from test_route53 import change, client, record


def test_guardrail_settings_tiers_atomic_validation_and_restart(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='settings.test', CallerReference='settings',
        ChangeGuardrails=[{'Name': 'NS_OCCLUSION_CHECK', 'Status': 'ENABLED'}])['HostedZone']['Id']
    expected = {
        'NS_FORMAT_CHECK': 'ENABLED', 'NS_DELEGATION_AUTHORITY_CHECK': 'ENABLED',
        'NS_OCCLUSION_CHECK': 'ENABLED', 'ALIAS_TARGET_CHECK': 'DISABLED',
        'ACTIVE_RECORD_CHECK': 'DISABLED', 'ACTIVE_DELEGATION_CHECK': 'DISABLED',
    }

    def settings():
        return {row['Name']: row['Status'] for row in
                api.get_hosted_zone(Id=zone)['HostedZone']['Features']['ChangeGuardrails']}

    assert settings() == expected
    for name in ['ALIAS_TARGET_CHECK', 'ACTIVE_RECORD_CHECK', 'ACTIVE_DELEGATION_CHECK']:
        error('InvalidInput', api.update_hosted_zone_features, HostedZoneId=zone,
              ChangeGuardrails=[{'Name': 'NS_OCCLUSION_CHECK', 'Status': 'DISABLED'},
                                {'Name': name, 'Status': 'ENABLED'}])
        assert settings() == expected
        error('InvalidInput', api.create_hosted_zone, Name='invalid.test', CallerReference=name,
              ChangeGuardrails=[{'Name': name, 'Status': 'ENABLED'}])
    for name, status in [('NS_FORMAT_CHECK', 'DISABLED'), ('NS_DELEGATION_AUTHORITY_CHECK', 'DISABLED'),
                         ('UNKNOWN_CHECK', 'ENABLED'), ('NS_OCCLUSION_CHECK', 'UNKNOWN')]:
        error('InvalidInput', api.update_hosted_zone_features, HostedZoneId=zone,
              ChangeGuardrails=[{'Name': name, 'Status': status}])
        assert settings() == expected
    api.update_hosted_zone_tier(HostedZoneId=zone, HostedZoneTier='ADVANCED')
    api.update_hosted_zone_features(HostedZoneId=zone,
        ChangeGuardrails=[{'Name': 'ALIAS_TARGET_CHECK', 'Status': 'ENABLED'}])
    expected['ALIAS_TARGET_CHECK'] = 'ENABLED'
    assert settings() == expected
    error('InvalidInput', api.update_hosted_zone_tier, HostedZoneId=zone, HostedZoneTier='STANDARD')
    emulator.stop()
    emulator()
    assert settings() == expected
    api.update_hosted_zone_features(HostedZoneId=zone,
        ChangeGuardrails=[{'Name': 'ALIAS_TARGET_CHECK', 'Status': 'DISABLED'}])
    api.update_hosted_zone_tier(HostedZoneId=zone, HostedZoneTier='STANDARD')
    expected['ALIAS_TARGET_CHECK'] = 'DISABLED'
    assert settings() == expected


def test_always_on_ns_format_and_local_delegation_authority(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='authority.test', CallerReference='authority')['HostedZone']['Id']
    child = api.create_hosted_zone(Name='child.authority.test', CallerReference='child')
    servers = child['DelegationSet']['NameServers']
    delegation = record('child.authority.test', 'NS', servers)
    change(api, zone, ('CREATE', delegation))
    for value in ['ns-1234.awsdns-56.og', 'ns-1234.awdns-56.org', 'ns-1234.awsdns-56.org.example.com',
                  'ns-1234.awsdns-56', 'ns-1234.awsdns-56.org,',
                  'ns-1234.awsdns-56.org ns-123.awsdns-12.com']:
        with pytest.raises(ClientError) as caught:
            change(api, zone, ('CREATE', record('bad.authority.test', 'NS', (value,))))
        assert caught.value.response['Error']['Code'] == 'InvalidChangeBatch'
        assert 'NS_FORMAT_CHECK' in str(caught.value)
    # Copying another zone's assigned servers is a dangling delegation.
    with pytest.raises(ClientError) as caught:
        change(api, zone, ('CREATE', record('wrong.authority.test', 'NS', servers)))
    assert caught.value.response['Error']['Code'] == 'InvalidChangeBatch'
    assert 'NS_DELEGATION_AUTHORITY_CHECK' in str(caught.value)
    # External providers are outside both always-on checks.
    change(api, zone, ('CREATE', record('external.authority.test', 'NS', ('dns.provider.example.', 'ns-1.dns-provider.example.'))))
    api.delete_hosted_zone(Id=child['HostedZone']['Id'])
    with pytest.raises(ClientError) as caught:
        change(api, zone, ('UPSERT', {**delegation, 'TTL': 120}))
    assert caught.value.response['Error']['Code'] == 'InvalidChangeBatch'
    assert 'NS_DELEGATION_AUTHORITY_CHECK' in str(caught.value)
    change(api, zone, ('DELETE', delegation))


def test_occlusion_exceptions_net_batches_rollback_history_and_restart(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='occlusion.test', CallerReference='occlusion',
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'},
        ChangeGuardrails=[{'Name': 'NS_OCCLUSION_CHECK', 'Status': 'ENABLED'}])['HostedZone']['Id']
    delegation = record('sub.occlusion.test', 'NS', ('ns.sub.occlusion.test.',))
    change(api, zone, ('CREATE', delegation),
           ('CREATE', record('sub.occlusion.test', 'DS', ('12345 13 2 ' + 'AB' * 32,))),
           ('CREATE', record('ns.sub.occlusion.test')),
           ('CREATE', record('ns.sub.occlusion.test', 'AAAA', ('2001:db8::1',))))
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    history = api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries']
    for hidden in [record('app.sub.occlusion.test'), record('sub.occlusion.test'),
                   record('ns.sub.occlusion.test', 'TXT', ('"not glue"',))]:
        with pytest.raises(ClientError) as caught:
            change(api, zone, ('CREATE', record('marker.occlusion.test')), ('CREATE', hidden))
        assert caught.value.response['Error']['Code'] == 'InvalidChangeBatch'
        assert 'NS_OCCLUSION_CHECK' in str(caught.value)
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
        assert api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries'] == history
    app = record('app.sub.occlusion.test')
    # Both directions are evaluated after the whole batch, independent of request order.
    change(api, zone, ('CREATE', app), ('DELETE', delegation))
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', delegation)))
    change(api, zone, ('CREATE', delegation), ('DELETE', app))
    emulator.stop()
    emulator()
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', app)))
    api.update_hosted_zone_features(HostedZoneId=zone,
        ChangeGuardrails=[{'Name': 'NS_OCCLUSION_CHECK', 'Status': 'DISABLED'}])
    change(api, zone, ('CREATE', app))
    api.update_hosted_zone_features(HostedZoneId=zone,
        ChangeGuardrails=[{'Name': 'NS_OCCLUSION_CHECK', 'Status': 'ENABLED'}])
    # Enabling does not change old records or prevent deleting an existing conflict.
    change(api, zone, ('DELETE', app))


def test_alias_target_checks_net_removal_weighted_survivors_and_retargeting(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='aliasguard.test', CallerReference='aliasguard',
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'},
        ChangeGuardrails=[{'Name': 'ALIAS_TARGET_CHECK', 'Status': 'ENABLED'}])['HostedZone']['Id']
    target = record('target.aliasguard.test')
    alias = {'Name': 'www.aliasguard.test', 'Type': 'A', 'AliasTarget': {
        'HostedZoneId': zone.split('/')[-1], 'DNSName': target['Name'], 'EvaluateTargetHealth': False}}
    change(api, zone, ('CREATE', target), ('CREATE', alias))
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    history = api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries']
    with pytest.raises(ClientError) as caught:
        change(api, zone, ('CREATE', record('marker.aliasguard.test')), ('DELETE', target))
    assert caught.value.response['Error']['Code'] == 'InvalidChangeBatch'
    assert 'ALIAS_TARGET_CHECK' in str(caught.value)
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    assert api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries'] == history
    updated = record(target['Name'], values=('192.0.2.22',))
    change(api, zone, ('UPSERT', updated))
    change(api, zone, ('DELETE', updated), ('CREATE', target))
    replacement = record('replacement.aliasguard.test')
    retargeted = {**alias, 'AliasTarget': {**alias['AliasTarget'], 'DNSName': replacement['Name']}}
    change(api, zone, ('DELETE', target), ('CREATE', replacement), ('UPSERT', retargeted))
    change(api, zone, ('DELETE', replacement), ('DELETE', retargeted))
    east = {**target, 'SetIdentifier': 'east', 'Weight': 1}
    west = {**target, 'SetIdentifier': 'west', 'Weight': 2}
    change(api, zone, ('CREATE', east), ('CREATE', west), ('CREATE', alias))
    change(api, zone, ('DELETE', east))
    error('InvalidChangeBatch', lambda: change(api, zone, ('DELETE', west)))
    change(api, zone, ('DELETE', west), ('DELETE', alias))


def test_private_zone_skips_delegation_authority_but_checks_format_and_occlusion(emulator):
    from test_instances import ec2_client

    _, endpoint, _ = emulator()
    api = client(endpoint)
    vpc = ec2_client(endpoint).create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    zone = api.create_hosted_zone(Name='privateguard.test', CallerReference='privateguard',
        VPC={'VPCId': vpc, 'VPCRegion': 'us-east-1'},
        ChangeGuardrails=[{'Name': 'NS_OCCLUSION_CHECK', 'Status': 'ENABLED'}])['HostedZone']['Id']
    # The documented valid AWS format passes without an authoritative public child zone.
    delegation = record('sub.privateguard.test', 'NS', ('ns-1234.awsdns-56.org',))
    change(api, zone, ('CREATE', delegation))
    with pytest.raises(ClientError) as caught:
        change(api, zone, ('CREATE', record('bad.privateguard.test', 'NS', ('ns-1234.awsdns-56.og', 'ns-1234.awdns-56.org',))))
    assert caught.value.response['Error']['Code'] == 'InvalidChangeBatch'
    assert 'NS_FORMAT_CHECK' in str(caught.value)
    with pytest.raises(ClientError) as caught:
        change(api, zone, ('CREATE', record('app.sub.privateguard.test')))
    assert caught.value.response['Error']['Code'] == 'InvalidChangeBatch'
    assert 'NS_OCCLUSION_CHECK' in str(caught.value)

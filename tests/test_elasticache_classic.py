"""Legacy security groups store metadata without starting a cache runtime."""
from datetime import datetime, timezone

import pytest
from botocore.exceptions import ClientError

from test_sns import client


def test_classic_security_group_lifecycle_tags_events_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache', account='123456789012')
    group = api.create_cache_security_group(
        CacheSecurityGroupName='Classic', Description='Legacy metadata',
        Tags=[{'Key': 'env', 'Value': 'local'}])['CacheSecurityGroup']
    assert group == {
        'OwnerId': '123456789012', 'CacheSecurityGroupName': 'classic',
        'Description': 'Legacy metadata', 'EC2SecurityGroups': [],
        'ARN': 'arn:aws:elasticache:us-east-1:123456789012:securitygroup:classic',
    }
    arn = group['ARN']
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'env', 'Value': 'local'}]
    api.add_tags_to_resource(ResourceName=arn, Tags=[{'Key': 'team', 'Value': 'cache'}])
    api.remove_tags_from_resource(ResourceName=arn, TagKeys=['env'])
    rule = dict(CacheSecurityGroupName='classic', EC2SecurityGroupName='web',
                EC2SecurityGroupOwnerId='1112-2233-3444')
    authorized = api.authorize_cache_security_group_ingress(**rule)['CacheSecurityGroup']
    assert authorized == dict(group, EC2SecurityGroups=[{
        'Status': 'authorizing', 'EC2SecurityGroupName': 'web',
        'EC2SecurityGroupOwnerId': '111222333444',
    }])
    authorized['EC2SecurityGroups'][0]['Status'] = 'authorized'
    assert api.describe_cache_security_groups(CacheSecurityGroupName='classic')['CacheSecurityGroups'] == [authorized]
    query = dict(SourceType='cache-security-group', SourceIdentifier='classic')
    events = api.describe_events(**query)['Events']
    assert [event['Message'].rsplit(' ', 1)[-1] for event in events] == ['created', 'modified']
    assert all(event['SourceIdentifier'] == 'classic' and event['SourceType'] == 'cache-security-group'
               and event['Date'].tzinfo and event['Date'] <= datetime.now(timezone.utc) for event in events)
    process.terminate()
    process.wait(timeout=20)
    emulator()
    assert api.describe_cache_security_groups(CacheSecurityGroupName='classic')['CacheSecurityGroups'] == [authorized]
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'team', 'Value': 'cache'}]
    assert api.describe_events(**query)['Events'] == events
    revoked = api.revoke_cache_security_group_ingress(**rule)['CacheSecurityGroup']
    assert revoked == dict(group, EC2SecurityGroups=[{
        'Status': 'revoking', 'EC2SecurityGroupName': 'web',
        'EC2SecurityGroupOwnerId': '111222333444',
    }])
    assert api.describe_cache_security_groups(CacheSecurityGroupName='classic')['CacheSecurityGroups'] == [group]
    response = api.delete_cache_security_group(CacheSecurityGroupName='classic')
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert [group['CacheSecurityGroupName'] for group in api.describe_cache_security_groups()['CacheSecurityGroups']] == ['default']
    assert [event['Message'].rsplit(' ', 1)[-1] for event in api.describe_events(**query)['Events']] == [
        'created', 'modified', 'modified', 'deleted']
    with pytest.raises(ClientError):
        api.list_tags_for_resource(ResourceName=arn)
    recreated = api.create_cache_security_group(CacheSecurityGroupName='classic', Description='Recreated')['CacheSecurityGroup']
    assert recreated['EC2SecurityGroups'] == []
    assert api.list_tags_for_resource(ResourceName=recreated['ARN'])['TagList'] == []
    assert api.describe_cache_clusters()['CacheClusters'] == []


def test_classic_security_group_authorizations_are_owner_scoped_and_errors_atomic(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache')
    api.create_cache_security_group(CacheSecurityGroupName='classic', Description='Legacy')
    rules = [dict(CacheSecurityGroupName='classic', EC2SecurityGroupName='web', EC2SecurityGroupOwnerId=owner)
             for owner in ['111222333444', '555666777888']]
    for rule in rules:
        api.authorize_cache_security_group_ingress(**rule)
    before = api.describe_cache_security_groups()['CacheSecurityGroups']
    events = api.describe_events()['Events']
    for operation, arguments, code, status in [
        (api.create_cache_security_group, dict(CacheSecurityGroupName='CLASSIC', Description='Duplicate'), 'CacheSecurityGroupAlreadyExists', 400),
        (api.authorize_cache_security_group_ingress, rules[0], 'AuthorizationAlreadyExists', 400),
        (api.revoke_cache_security_group_ingress, dict(rules[0], EC2SecurityGroupName='missing'), 'AuthorizationNotFound', 404),
        (api.revoke_cache_security_group_ingress, dict(rules[0], EC2SecurityGroupOwnerId='999999999999'), 'AuthorizationNotFound', 404),
    ]:
        with pytest.raises(ClientError) as error:
            operation(**arguments)
        assert error.value.response['Error']['Code'] == code
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == status
    assert api.describe_cache_security_groups()['CacheSecurityGroups'] == before
    assert api.describe_events()['Events'] == events
    api.revoke_cache_security_group_ingress(**rules[0])
    remaining = api.describe_cache_security_groups(CacheSecurityGroupName='classic')['CacheSecurityGroups'][0]['EC2SecurityGroups']
    assert remaining == [{'Status': 'authorized', 'EC2SecurityGroupName': 'web',
                          'EC2SecurityGroupOwnerId': '555666777888'}]
    for operation, arguments in [
        (api.describe_cache_security_groups, {}), (api.delete_cache_security_group, {}),
        (api.authorize_cache_security_group_ingress, dict(EC2SecurityGroupName='web', EC2SecurityGroupOwnerId='111222333444')),
        (api.revoke_cache_security_group_ingress, dict(EC2SecurityGroupName='web', EC2SecurityGroupOwnerId='111222333444')),
    ]:
        with pytest.raises(ClientError) as error:
            operation(CacheSecurityGroupName='missing', **arguments)
        assert error.value.response['Error']['Code'] == 'CacheSecurityGroupNotFound'
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 404


def test_classic_security_group_pagination_and_account_region_isolation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache')
    for number in range(23):
        api.create_cache_security_group(CacheSecurityGroupName=f'classic{number:02}', Description='Paging')
    pages = list(api.get_paginator('describe_cache_security_groups').paginate(PaginationConfig={'PageSize': 20}))
    assert [len(page['CacheSecurityGroups']) for page in pages] == [20, 4]
    assert [group['CacheSecurityGroupName'] for page in pages for group in page['CacheSecurityGroups']] == [
        f'classic{number:02}' for number in range(23)] + ['default']
    assert 'Marker' not in pages[-1]
    marker = pages[0]['Marker']
    for other in [client(endpoint, 'elasticache', account='111222333444'),
                  client(endpoint, 'elasticache', region='eu-west-1')]:
        assert [group['CacheSecurityGroupName'] for group in other.describe_cache_security_groups()['CacheSecurityGroups']] == ['default']
        with pytest.raises(ClientError, match='CacheSecurityGroupNotFound'):
            other.delete_cache_security_group(CacheSecurityGroupName='classic00')
        with pytest.raises(ClientError, match='InvalidParameterValue'):
            other.describe_cache_security_groups(Marker=marker)
        created = other.create_cache_security_group(CacheSecurityGroupName='classic00', Description='Independent')['CacheSecurityGroup']
        assert created['Description'] == 'Independent'
        assert other.describe_events(SourceType='cache-security-group')['Events'][0]['SourceIdentifier'] == 'classic00'
    assert api.describe_cache_security_groups(CacheSecurityGroupName='classic00')['CacheSecurityGroups'][0]['Description'] == 'Paging'
    for arguments in [{'MaxRecords': 19}, {'MaxRecords': 101}, {'Marker': 'invalid'},
                      {'Marker': marker, 'CacheSecurityGroupName': 'classic00'}]:
        with pytest.raises(ClientError, match='InvalidParameterValue'):
            api.describe_cache_security_groups(**arguments)
    with pytest.raises(ClientError, match='InvalidParameterValue'):
        api.describe_cache_parameter_groups(Marker=marker)


def test_classic_security_group_invalid_creation_leaves_no_metadata(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache')
    for name in ['', 'Default', 'bad name', 'a' * 256]:
        with pytest.raises(ClientError, match='InvalidParameterValue'):
            api.create_cache_security_group(CacheSecurityGroupName=name, Description='Invalid')
    with pytest.raises(ClientError, match='TagQuotaPerResourceExceeded'):
        api.create_cache_security_group(CacheSecurityGroupName='classic', Description='Invalid tags',
                                        Tags=[{'Key': str(i), 'Value': 'x'} for i in range(51)])
    assert [group['CacheSecurityGroupName'] for group in api.describe_cache_security_groups()['CacheSecurityGroups']] == ['default']
    assert api.describe_events(SourceType='cache-security-group')['Events'] == []


def test_classic_default_security_group_cannot_be_deleted(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache')
    default = api.describe_cache_security_groups(CacheSecurityGroupName='default')['CacheSecurityGroups']
    assert len(default) == 1
    assert default[0]['CacheSecurityGroupName'] == 'default'
    assert default[0]['EC2SecurityGroups'] == []
    with pytest.raises(ClientError, match='InvalidCacheSecurityGroupState'):
        api.delete_cache_security_group(CacheSecurityGroupName='default')
    assert api.describe_cache_security_groups(CacheSecurityGroupName='default')['CacheSecurityGroups'] == default

"""SES dedicated pools use preprovisioned documentation IPs and local SQLite only."""
import json
import os
import sqlite3

import pytest

from test_rds import error
from test_ses import inbox
from test_ses_tenants import arn, client, send, start


DEFAULT_POOL = 'ses-default-dedicated-pool'
IPS = ['192.0.2.10', '198.51.100.20', '203.0.113.30']


@pytest.fixture
def dedicated_ips(emulator):
    process, endpoint, state, api = start(emulator)
    with sqlite3.connect(state) as db:
        for ip in IPS:
            document = dict(Ip=ip, WarmupStatus='IN_PROGRESS', WarmupPercentage=0,
                            PoolName=DEFAULT_POOL)
            db.execute('INSERT INTO ses_resources(account,region,kind,name,document,created) VALUES(?,?,?,?,?,?)',
                       ('000000000000', 'us-east-1', 'dedicated-ip', ip, json.dumps(document), 0))
    return process, endpoint, state, api


def test_pool_lifecycle_tags_scaling_restart_and_recreation(emulator):
    process, _, _, api = start(emulator)
    api.create_dedicated_ip_pool(PoolName='standard', Tags=[{'Key': 'owner', 'Value': 'local'}])
    api.create_dedicated_ip_pool(PoolName='managed', ScalingMode='MANAGED')
    assert api.get_dedicated_ip_pool(PoolName='standard')['DedicatedIpPool'] == {
        'PoolName': 'standard', 'ScalingMode': 'STANDARD'}
    assert api.get_dedicated_ip_pool(PoolName='managed')['DedicatedIpPool']['ScalingMode'] == 'MANAGED'
    assert api.get_dedicated_ips(PoolName='standard')['DedicatedIps'] == []
    assert api.get_dedicated_ips(PoolName='managed')['DedicatedIps'] == []
    resource = arn('dedicated-ip-pool', 'standard')
    assert api.list_tags_for_resource(ResourceArn=resource)['Tags'] == [{'Key': 'owner', 'Value': 'local'}]
    api.tag_resource(ResourceArn=resource, Tags=[{'Key': 'owner', 'Value': 'updated'}, {'Key': 'stage', 'Value': 'test'}])
    api.untag_resource(ResourceArn=resource, TagKeys=['stage'])
    api.put_dedicated_ip_pool_scaling_attributes(PoolName='standard', ScalingMode='MANAGED')
    error('BadRequestException', api.put_dedicated_ip_pool_scaling_attributes,
          PoolName='standard', ScalingMode='STANDARD')
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    assert api.get_dedicated_ip_pool(PoolName='standard')['DedicatedIpPool']['ScalingMode'] == 'MANAGED'
    assert api.list_tags_for_resource(ResourceArn=resource)['Tags'] == [{'Key': 'owner', 'Value': 'updated'}]
    api.delete_dedicated_ip_pool(PoolName='standard')
    error('NotFoundException', api.get_dedicated_ip_pool, PoolName='standard')
    error('NotFoundException', api.list_tags_for_resource, ResourceArn=resource)
    api.create_dedicated_ip_pool(PoolName='standard')
    assert api.list_tags_for_resource(ResourceArn=resource)['Tags'] == []
    assert api.get_dedicated_ip_pool(PoolName='standard')['DedicatedIpPool']['ScalingMode'] == 'STANDARD'


def test_pool_pagination_and_account_region_scope(emulator):
    _, endpoint, _, api = start(emulator)
    for name in ['alpha', 'bravo', 'charlie']:
        api.create_dedicated_ip_pool(PoolName=name)
    names = []
    request = {'PageSize': 1}
    while True:
        page = api.list_dedicated_ip_pools(**request)
        names.extend(page['DedicatedIpPools'])
        if 'NextToken' not in page:
            break
        request['NextToken'] = page['NextToken']
    assert names == ['alpha', 'bravo', 'charlie']
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        assert scoped.list_dedicated_ip_pools()['DedicatedIpPools'] == []
        error('NotFoundException', scoped.get_dedicated_ip_pool, PoolName='alpha')
        scoped.create_dedicated_ip_pool(PoolName='alpha', ScalingMode='MANAGED')
    assert api.get_dedicated_ip_pool(PoolName='alpha')['DedicatedIpPool']['ScalingMode'] == 'STANDARD'


def test_ip_move_warmup_pagination_delete_and_restart(emulator, dedicated_ips):
    process, endpoint, _, api = dedicated_ips
    api.create_dedicated_ip_pool(PoolName='outbound')
    for ip in IPS[:2]:
        api.put_dedicated_ip_in_pool(Ip=ip, DestinationPoolName='outbound')
    first = api.get_dedicated_ips(PoolName='outbound', PageSize=1)
    second = api.get_dedicated_ips(PoolName='outbound', PageSize=1, NextToken=first['NextToken'])
    assert [row['Ip'] for row in first['DedicatedIps'] + second['DedicatedIps']] == IPS[:2]
    assert 'NextToken' not in second
    assert {row['Ip'] for row in api.get_dedicated_ips()['DedicatedIps']} == set(IPS)
    assert [row['Ip'] for row in api.get_dedicated_ips(PoolName=DEFAULT_POOL)['DedicatedIps']] == IPS[2:]
    for percentage, status in [(35, 'IN_PROGRESS'), (100, 'DONE'), (0, 'IN_PROGRESS')]:
        api.put_dedicated_ip_warmup_attributes(Ip=IPS[0], WarmupPercentage=percentage)
        ip = api.get_dedicated_ip(Ip=IPS[0])['DedicatedIp']
        assert ip == dict(Ip=IPS[0], PoolName='outbound', WarmupPercentage=percentage, WarmupStatus=status)
    api.put_dedicated_ip_warmup_attributes(Ip=IPS[0], WarmupPercentage=75)
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        assert scoped.get_dedicated_ips()['DedicatedIps'] == []
        error('NotFoundException', scoped.get_dedicated_ip, Ip=IPS[0])
        error('NotFoundException', scoped.put_dedicated_ip_in_pool, Ip=IPS[0], DestinationPoolName=DEFAULT_POOL)
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    assert api.get_dedicated_ip(Ip=IPS[0])['DedicatedIp']['WarmupPercentage'] == 75
    assert api.get_dedicated_ip(Ip=IPS[0])['DedicatedIp']['PoolName'] == 'outbound'
    api.put_dedicated_ip_in_pool(Ip=IPS[1], DestinationPoolName=DEFAULT_POOL)
    api.delete_dedicated_ip_pool(PoolName='outbound')
    assert {row['Ip'] for row in api.get_dedicated_ips(PoolName=DEFAULT_POOL)['DedicatedIps']} == set(IPS)
    assert api.get_dedicated_ip(Ip=IPS[0])['DedicatedIp']['WarmupPercentage'] == 75


def test_managed_conversion_of_assigned_ips(dedicated_ips):
    _, _, _, api = dedicated_ips
    api.create_dedicated_ip_pool(PoolName='outbound')
    api.put_dedicated_ip_in_pool(Ip=IPS[0], DestinationPoolName='outbound')
    api.put_dedicated_ip_pool_scaling_attributes(PoolName='outbound', ScalingMode='MANAGED')
    assert api.get_dedicated_ip(Ip=IPS[0])['DedicatedIp'] == dict(
        Ip=IPS[0], PoolName='outbound', WarmupStatus='NOT_APPLICABLE', WarmupPercentage=-1)
    error('BadRequestException', api.put_dedicated_ip_warmup_attributes, Ip=IPS[0], WarmupPercentage=50)
    error('BadRequestException', api.put_dedicated_ip_in_pool, Ip=IPS[0], DestinationPoolName=DEFAULT_POOL)
    error('BadRequestException', api.put_dedicated_ip_in_pool, Ip=IPS[1], DestinationPoolName='outbound')
    api.delete_dedicated_ip_pool(PoolName='outbound')
    error('NotFoundException', api.get_dedicated_ip, Ip=IPS[0])
    assert {row['Ip'] for row in api.get_dedicated_ips()['DedicatedIps']} == set(IPS[1:])


def test_pool_errors_leave_resources_unchanged(dedicated_ips):
    _, _, _, api = dedicated_ips
    api.create_dedicated_ip_pool(PoolName='outbound')
    error('AlreadyExistsException', api.create_dedicated_ip_pool, PoolName='outbound', ScalingMode='MANAGED')
    for name in ['invalid name', 'invalid/name']:
        error('BadRequestException', api.create_dedicated_ip_pool, PoolName=name)
    error('BadRequestException', api.create_dedicated_ip_pool, PoolName='invalid', ScalingMode='INVALID')
    error('NotFoundException', api.get_dedicated_ip_pool, PoolName='invalid')
    error('BadRequestException', api.put_dedicated_ip_pool_scaling_attributes, PoolName='outbound', ScalingMode='INVALID')
    for operation in [api.get_dedicated_ip_pool, api.delete_dedicated_ip_pool, api.get_dedicated_ips]:
        error('NotFoundException', operation, PoolName='missing')
    error('NotFoundException', api.put_dedicated_ip_pool_scaling_attributes, PoolName='missing', ScalingMode='MANAGED')
    error('NotFoundException', api.get_dedicated_ip, Ip='192.0.2.99')
    error('NotFoundException', api.put_dedicated_ip_warmup_attributes, Ip='192.0.2.99', WarmupPercentage=50)
    error('NotFoundException', api.put_dedicated_ip_in_pool, Ip='192.0.2.99', DestinationPoolName='outbound')
    error('NotFoundException', api.put_dedicated_ip_in_pool, Ip=IPS[0], DestinationPoolName='missing')
    for percentage in [-1, 101]:
        error('BadRequestException', api.put_dedicated_ip_warmup_attributes, Ip=IPS[0], WarmupPercentage=percentage)
    error('BadRequestException', api.list_dedicated_ip_pools, NextToken='invalid-token')
    error('BadRequestException', api.get_dedicated_ips, NextToken='invalid-token')
    assert api.get_dedicated_ip_pool(PoolName='outbound')['DedicatedIpPool']['ScalingMode'] == 'STANDARD'
    assert api.get_dedicated_ip(Ip=IPS[0])['DedicatedIp'] == dict(
        Ip=IPS[0], PoolName=DEFAULT_POOL, WarmupStatus='IN_PROGRESS', WarmupPercentage=0)


def test_configuration_follows_current_pool_membership(dedicated_ips):
    _, endpoint, _, api = dedicated_ips
    api.create_email_identity(EmailIdentity='example.test')
    options = dict(ConfigurationSetName='local', DeliveryOptions={'SendingPoolName': 'standard'})
    error('NotFoundException', api.create_configuration_set, **options)
    api.create_dedicated_ip_pool(PoolName='standard')
    api.put_dedicated_ip_in_pool(Ip=IPS[0], DestinationPoolName='standard')
    api.create_configuration_set(**options)
    error('BadRequestException', api.delete_dedicated_ip_pool, PoolName='standard')
    send(api, ConfigurationSetName='local')
    record = inbox(endpoint)[0]
    assert record['SendingPoolName'] == 'standard' and record['OutgoingIp'] == IPS[0]
    api.put_dedicated_ip_in_pool(Ip=IPS[0], DestinationPoolName=DEFAULT_POOL)
    result = send(api, ConfigurationSetName='local')
    assert 'OutgoingIp' not in inbox(endpoint, id=result['MessageId'])[0]
    api.put_configuration_set_delivery_options(ConfigurationSetName='local')
    api.delete_dedicated_ip_pool(PoolName='standard')

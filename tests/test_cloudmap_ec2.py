"""Cloud Map resolves EC2 instances from the native EC2 catalog."""
import json
import sqlite3

import pytest

from test_cloudmap_independent import operation
from test_discovered_logs import services
from test_ec2_instance_reservations import seed, instance
from test_launch_templates import error
from test_servicediscovery import client


def seed_instance(endpoint, database):
    ec2, iid, _, _ = seed(endpoint, database)
    # Persisted EC2 metadata avoids launching a guest for a discovery-only test.
    addresses = {
        'privateIpAddress': '10.20.0.10',
        'ipAddress': '198.51.100.10',
    }
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_patch(document, ?) "
                   "WHERE kind='instance' AND id=?", (json.dumps(addresses), iid))
    assert instance(ec2, iid)['PrivateIpAddress'] == '10.20.0.10'
    return ec2, iid


@pytest.fixture(params=['combined', 'independent'])
def cloudmap_ec2(request, emulator, services):
    if request.param == 'combined':
        _, endpoint, database = emulator()
        cloud_endpoint = endpoint
    else:
        _, endpoint, database = services('ec2')
        _, cloud_endpoint, _ = services('servicediscovery')
    ec2, iid = seed_instance(endpoint, database)
    api = client(cloud_endpoint, key='123456789012')
    ns = operation(api, api.create_http_namespace(Name='ec2-http'))['Targets']['NAMESPACE']
    svc = api.create_service(Name='worker', NamespaceId=ns,
                             HealthCheckCustomConfig={'FailureThreshold': 1})['Service']['Id']
    return api, ec2, iid, svc


def test_ec2_registration_resolves_primary_private_ip_and_health(cloudmap_ec2):
    api, _, iid, svc = cloudmap_ec2
    attrs = {'AWS_EC2_INSTANCE_ID': iid}
    operation(api, api.register_instance(ServiceId=svc, InstanceId='healthy', Attributes=attrs))
    expected = {**attrs, 'AWS_INSTANCE_IPV4': '10.20.0.10'}
    assert api.get_instance(ServiceId=svc, InstanceId='healthy')['Instance']['Attributes'] == expected
    operation(api, api.register_instance(ServiceId=svc, InstanceId='unhealthy',
                                         Attributes={**attrs, 'AWS_INIT_HEALTH_STATUS': 'UNHEALTHY'}))
    assert api.get_instance(ServiceId=svc, InstanceId='unhealthy')['Instance']['Attributes'] == {**expected, 'AWS_INIT_HEALTH_STATUS': 'UNHEALTHY'}
    assert api.get_instances_health_status(ServiceId=svc)['Status'] == {
        'healthy': 'HEALTHY', 'unhealthy': 'UNHEALTHY'}
    found = api.discover_instances(NamespaceName='ec2-http', ServiceName='worker',
                                   QueryParameters={'AWS_EC2_INSTANCE_ID': iid})['Instances']
    assert [item['InstanceId'] for item in found] == ['healthy']
    assert found[0]['Attributes'] == expected
    assert {item['InstanceId'] for item in api.discover_instances(
        NamespaceName='ec2-http', ServiceName='worker', HealthStatus='ALL')['Instances']} == {
            'healthy', 'unhealthy'}
    for name in ['healthy', 'unhealthy']:
        operation(api, api.deregister_instance(ServiceId=svc, InstanceId=name))
    assert api.list_instances(ServiceId=svc)['Instances'] == []


def test_invalid_ec2_registration_preserves_instances_and_revision(cloudmap_ec2):
    api, _, iid, svc = cloudmap_ec2
    attrs = {'AWS_EC2_INSTANCE_ID': iid}
    operation(api, api.register_instance(ServiceId=svc, InstanceId='existing', Attributes=attrs))
    before = api.get_instance(ServiceId=svc, InstanceId='existing')['Instance']
    revision = api.discover_instances_revision(NamespaceName='ec2-http', ServiceName='worker')['InstancesRevision']
    invalid = [{'AWS_EC2_INSTANCE_ID': 'i-00000000000000000'}]
    invalid += [{**attrs, key: value} for key, value in [
        ('AWS_INSTANCE_IPV4', '10.20.0.99'), ('AWS_INSTANCE_IPV6', '2001:db8::1'),
        ('AWS_INSTANCE_PORT', '8080'), ('AWS_INSTANCE_CNAME', 'example.test'),
        ('custom', 'value'), ('AWS_INIT_HEALTH_STATUS', 'INVALID'),
    ]]
    for attributes in invalid:
        for name in ['new', 'existing']:
            error('InvalidInput', api.register_instance, ServiceId=svc,
                  InstanceId=name, Attributes=attributes)
        assert api.get_instance(ServiceId=svc, InstanceId='existing')['Instance'] == before
        assert [item['Id'] for item in api.list_instances(ServiceId=svc)['Instances']] == ['existing']
        assert api.discover_instances_revision(NamespaceName='ec2-http', ServiceName='worker')['InstancesRevision'] == revision


@pytest.mark.parametrize('kind', ['public', 'private'])
def test_ec2_registration_rejects_dns_namespaces(emulator, kind):
    _, endpoint, database = emulator()
    ec2, iid = seed_instance(endpoint, database)
    api = client(endpoint, key='123456789012')
    args = {}
    if kind == 'private':
        args['Vpc'] = ec2.create_vpc(CidrBlock='10.21.0.0/16')['Vpc']['VpcId']
    ns = operation(api, getattr(api, 'create_' + kind + '_dns_namespace')(
        Name='ec2-dns.test', **args))['Targets']['NAMESPACE']
    svc = api.create_service(Name='worker', NamespaceId=ns,
                             DnsConfig={'DnsRecords': [{'Type': 'A', 'TTL': 30}]})['Service']['Id']
    error('InvalidInput', api.register_instance, ServiceId=svc, InstanceId='one',
          Attributes={'AWS_EC2_INSTANCE_ID': iid})
    assert api.list_instances(ServiceId=svc)['Instances'] == []


def test_ec2_lookup_respects_account_and_region(cloudmap_ec2):
    api, _, iid, _ = cloudmap_ec2
    for account, region in [('111122223333', 'us-east-1'), ('123456789012', 'us-west-2')]:
        other = client(api.meta.endpoint_url, region=region, key=account)
        ns = operation(other, other.create_http_namespace(Name='other'))['Targets']['NAMESPACE']
        svc = other.create_service(Name='worker', NamespaceId=ns)['Service']['Id']
        error('InvalidInput', other.register_instance, ServiceId=svc, InstanceId='one',
              Attributes={'AWS_EC2_INSTANCE_ID': iid})
        assert other.list_instances(ServiceId=svc)['Instances'] == []


def test_registration_replay_while_ec2_is_offline(services):
    process, endpoint, database = services('ec2')
    _, cloud_endpoint, _ = services('servicediscovery')
    _, iid = seed_instance(endpoint, database)
    api = client(cloud_endpoint, key='123456789012')
    ns = operation(api, api.create_http_namespace(Name='offline'))['Targets']['NAMESPACE']
    svc = api.create_service(Name='worker', NamespaceId=ns)['Service']['Id']
    request = dict(ServiceId=svc, InstanceId='one', CreatorRequestId='replay',
                   Attributes={'AWS_EC2_INSTANCE_ID': iid})
    original = api.register_instance(**request)
    operation(api, original)
    process.terminate()
    assert process.wait(timeout=20) == 0
    assert api.register_instance(**request)['OperationId'] == original['OperationId']
    error('DuplicateRequest', api.register_instance, **{**request, 'InstanceId': 'other'})
    assert api.get_instance(ServiceId=svc, InstanceId='one')['Instance']['Attributes']['AWS_INSTANCE_IPV4'] == '10.20.0.10'

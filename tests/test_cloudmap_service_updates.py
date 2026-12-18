"""Service updates preserve Cloud Map state across both process layouts."""
import pytest
import requests

from test_cloudmap_independent import independent, operation
from test_discovered_logs import services
from test_launch_templates import error
from test_route53 import client as route53
from test_route53_dns import query, values
from test_servicediscovery import client, start


@pytest.fixture(params=['combined', 'independent'])
def cloudmap(request):
    if request.param == 'independent':
        api, r53, _, _, _, _, host, port = request.getfixturevalue('independent')
    else:
        _, endpoint, _, host, port = start(request.getfixturevalue('emulator'))
        api, r53 = client(endpoint), route53(endpoint)
    return api, r53, host, port


@pytest.mark.parametrize('update', [
    {'Description': 'changed'},
    {'Description': 'changed', 'DnsConfig': {'DnsRecords': [{'Type': 'A', 'TTL': 60}]}},
])
def test_http_namespace_update_service_invalid_input_rolls_back(cloudmap, name, update):
    api, _, _, _ = cloudmap
    namespace = operation(api, api.create_http_namespace(Name=name))['Targets']['NAMESPACE']
    service = api.create_service(Name='worker', NamespaceId=namespace, Description='original',
                                 HealthCheckCustomConfig={'FailureThreshold': 1})['Service']
    operation(api, api.register_instance(ServiceId=service['Id'], InstanceId='one', Attributes={'stage': 'local'}))
    before = api.get_service(Id=service['Id'])['Service']
    instances = api.list_instances(ServiceId=service['Id'])['Instances']
    revision = api.discover_instances_revision(NamespaceName=name, ServiceName='worker')['InstancesRevision']
    error('InvalidInput', api.update_service, Id=service['Id'], Service=update)
    assert api.get_service(Id=service['Id'])['Service'] == before
    assert api.list_instances(ServiceId=service['Id'])['Instances'] == instances
    assert api.discover_instances_revision(NamespaceName=name, ServiceName='worker')['InstancesRevision'] == revision


def test_omitting_dns_config_converts_public_service_and_removes_records(cloudmap, name):
    api, r53, host, port = cloudmap
    namespace = operation(api, api.create_public_dns_namespace(Name=name + '.test'))['Targets']['NAMESPACE']
    ns = api.get_namespace(Id=namespace)['Namespace']
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    baseline = r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    service = api.create_service(Name='api', NamespaceId=namespace,
                                 DnsConfig={'DnsRecords': [{'Type': 'A', 'TTL': 30}, {'Type': 'AAAA', 'TTL': 30}]},
                                 HealthCheckCustomConfig={'FailureThreshold': 1})['Service']
    for instance, suffix in [('one', '1'), ('two', '2')]:
        operation(api, api.register_instance(ServiceId=service['Id'], InstanceId=instance,
                                             Attributes={'AWS_INSTANCE_IPV4': '192.0.2.' + suffix,
                                                         'AWS_INSTANCE_IPV6': '2001:db8::' + suffix}))
    fqdn = 'api.' + ns['Name']
    assert values(query(host, port, fqdn)) == {'192.0.2.1', '192.0.2.2'}
    assert values(query(host, port, fqdn, 'AAAA')) == {'2001:db8::1', '2001:db8::2'}
    instances = api.list_instances(ServiceId=service['Id'])['Instances']
    retained = {'DnsRecords': [{'Type': 'A', 'TTL': 75}]}
    operation(api, api.update_service(Id=service['Id'], Service={'DnsConfig': retained}))
    answer = query(host, port, fqdn)
    assert answer.answer[0].ttl == 75 and values(answer) == {'192.0.2.1', '192.0.2.2'}
    assert not query(host, port, fqdn, 'AAAA').answer
    error('InvalidInput', api.update_service, Id=service['Id'],
          Service={'DnsConfig': {'DnsRecords': [{'Type': 'AAAA', 'TTL': 30}]}})
    assert api.get_service(Id=service['Id'])['Service']['DnsConfig']['DnsRecords'] == retained['DnsRecords']
    operation(api, api.update_service(Id=service['Id'], Service={'Description': 'HTTP discovery'}))
    updated = api.get_service(Id=service['Id'])['Service']
    assert updated['Type'] == 'HTTP'
    assert 'DnsConfig' not in updated
    assert updated['Description'] == 'HTTP discovery'
    assert updated['HealthCheckCustomConfig'] == service['HealthCheckCustomConfig']
    assert updated['InstanceCount'] == 2
    assert api.list_instances(ServiceId=service['Id'])['Instances'] == instances
    assert {row['InstanceId'] for row in api.discover_instances(NamespaceName=ns['Name'], ServiceName='api')['Instances']} == {'one', 'two'}
    assert r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == baseline
    assert values(query(host, port, fqdn)) == set()
    assert values(query(host, port, fqdn, 'AAAA')) == set()


def test_service_attributes_cumulative_limit_and_updates_at_limit(cloudmap, name):
    api, _, _, _ = cloudmap
    namespace = operation(api, api.create_http_namespace(Name=name))['Targets']['NAMESPACE']
    service = api.create_service(Name='worker', NamespaceId=namespace)['Service']['Id']
    attributes = {f'key-{index}': 'original' for index in range(30)}
    api.update_service_attributes(ServiceId=service, Attributes=attributes)
    error('ServiceAttributesLimitExceededException', api.update_service_attributes,
          ServiceId=service, Attributes={'key-0': 'must roll back', 'extra': '31st'})
    assert api.get_service_attributes(ServiceId=service)['ServiceAttributes']['Attributes'] == attributes
    api.update_service_attributes(ServiceId=service, Attributes={'key-0': 'updated'})
    attributes['key-0'] = 'updated'
    for invalid in [list(attributes) + ['extra'], ['key-0', 'x' * 256]]:
        error('InvalidInput', api.delete_service_attributes, ServiceId=service, Attributes=invalid)
    assert api.get_service_attributes(ServiceId=service)['ServiceAttributes']['Attributes'] == attributes
    api.delete_service_attributes(ServiceId=service, Attributes=['key-0'])
    del attributes['key-0']
    api.update_service_attributes(ServiceId=service, Attributes={'new': 'replacement'})
    attributes['new'] = 'replacement'
    assert api.get_service_attributes(ServiceId=service)['ServiceAttributes']['Attributes'] == attributes


def test_service_attribute_limits_count_unicode_characters(cloudmap, name):
    api, _, _, _ = cloudmap
    namespace = operation(api, api.create_http_namespace(Name=name))['Targets']['NAMESPACE']
    service = api.create_service(Name='worker', NamespaceId=namespace)['Service']['Id']
    attributes = {'界' * 255: '😀' * 1024}
    api.update_service_attributes(ServiceId=service, Attributes=attributes)
    assert api.get_service_attributes(ServiceId=service)['ServiceAttributes']['Attributes'] == attributes
    for invalid in [{'界' * 256: 'value'}, {'key': '😀' * 1025}]:
        error('InvalidInput', api.update_service_attributes, ServiceId=service, Attributes=invalid)
        assert api.get_service_attributes(ServiceId=service)['ServiceAttributes']['Attributes'] == attributes


def test_empty_service_attribute_requests_are_rejected_on_json_wire(cloudmap, name):
    api, _, _, _ = cloudmap
    namespace = operation(api, api.create_http_namespace(Name=name))['Targets']['NAMESPACE']
    service = api.create_service(Name='worker', NamespaceId=namespace)['Service']['Id']
    api.update_service_attributes(ServiceId=service, Attributes={'keep': 'value'})
    for action, empty in [('UpdateServiceAttributes', {}), ('DeleteServiceAttributes', [])]:
        response = requests.post(api.meta.endpoint_url, timeout=5,
                                 headers={'X-Amz-Target': 'Route53AutoNaming_v20170314.' + action,
                                          'Content-Type': 'application/x-amz-json-1.1'},
                                 json={'ServiceId': service, 'Attributes': empty})
        assert response.status_code == 400 and response.json()['__type'] == 'InvalidInput'
    assert api.get_service_attributes(ServiceId=service)['ServiceAttributes']['Attributes'] == {'keep': 'value'}

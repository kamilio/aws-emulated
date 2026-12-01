"""EC2 interface retries must not allocate more addresses or orphan resources."""
from concurrent.futures import ThreadPoolExecutor
import sqlite3

import requests

from test_ec2_acls import client
from test_ec2_defaults import open_emulator
from test_launch_templates import error


def network(api, index=0):
    vpc = api.create_vpc(CidrBlock=f'10.{110 + index}.0.0/16')['Vpc']['VpcId']
    subnet = api.create_subnet(VpcId=vpc, CidrBlock=f'10.{110 + index}.0.0/28')['Subnet']['SubnetId']
    groups = [api.create_security_group(VpcId=vpc, GroupName=f'group-{i}', Description='retry test')['GroupId'] for i in range(2)]
    return vpc, subnet, groups


def available(api, subnet):
    return api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']


def test_concurrent_retries_restart_updates_and_deleted_interface(emulator):
    process, endpoint, _, api = open_emulator(emulator)
    vpc, subnet, groups = network(api)
    initial = available(api, subnet)
    arguments = dict(SubnetId=subnet, Groups=groups, SecondaryPrivateIpAddressCount=2,
        Description='owned interface', ClientToken='interface-retry',
        TagSpecifications=[{'ResourceType': 'network-interface', 'Tags': [
            {'Key': 'Name', 'Value': 'original'}, {'Key': 'Environment', 'Value': 'test'}]}])
    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(lambda _: api.create_network_interface(**arguments), range(8)))
    assert len({r['NetworkInterface']['NetworkInterfaceId'] for r in responses}) == 1
    assert all(r['ClientToken'] == arguments['ClientToken'] for r in responses), [(r.status_code, r.text) for r in responses]
    interface = responses[0]['NetworkInterface']; identifier = interface['NetworkInterfaceId']
    assert available(api, subnet) == initial - 3
    api.modify_network_interface_attribute(NetworkInterfaceId=identifier, Description={'Value': 'changed'})
    api.create_tags(Resources=[identifier], Tags=[{'Key': 'Name', 'Value': 'changed'}])
    # Request set order is not part of identity; mutable resource values are not the original request.
    reordered = dict(arguments, Groups=groups[::-1], TagSpecifications=[{
        'ResourceType': 'network-interface', 'Tags': arguments['TagSpecifications'][0]['Tags'][::-1]}])
    assert api.create_network_interface(**reordered)['NetworkInterface']['Description'] == 'changed'
    for changed in [dict(Description='different'), dict(SecondaryPrivateIpAddressCount=1), dict(Groups=groups[:1]),
                    dict(TagSpecifications=[{'ResourceType': 'network-interface', 'Tags': [{'Key': 'Name', 'Value': 'different'}]}])]:
        error('IdempotentParameterMismatch', api.create_network_interface, **dict(arguments, **changed))
    process.kill(); process.wait(timeout=15); open_emulator(emulator)
    assert api.create_network_interface(**arguments)['NetworkInterface']['NetworkInterfaceId'] == identifier
    assert available(api, subnet) == initial - 3
    api.delete_network_interface(NetworkInterfaceId=identifier)
    assert available(api, subnet) == initial
    api.delete_subnet(SubnetId=subnet)
    for group in groups: api.delete_security_group(GroupId=group)
    api.delete_vpc(VpcId=vpc)
    # Delayed requests must not resurrect a deleted interface or need its old subnet.
    assert api.create_network_interface(**arguments)['NetworkInterface']['NetworkInterfaceId'] == identifier
    assert api.describe_network_interfaces()['NetworkInterfaces'] == []


def test_failed_checkpoint_rolls_back_interface_addresses_and_token(emulator):
    _, _, database, api = open_emulator(emulator)
    _, subnet, groups = network(api)
    initial = available(api, subnet)
    arguments = dict(SubnetId=subnet, Groups=groups, ClientToken='rollback', SecondaryPrivateIpAddressCount=3)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_interface_retry BEFORE INSERT ON ec2_interface_requests BEGIN SELECT RAISE(FAIL,'retry checkpoint failure'); END")
    error('InternalError', api.create_network_interface, **arguments)
    assert api.describe_network_interfaces()['NetworkInterfaces'] == []
    assert available(api, subnet) == initial
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ec2_interface_requests').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_interface_retry')
    first = api.create_network_interface(**arguments)['NetworkInterface']
    assert api.create_network_interface(**arguments)['NetworkInterface'] == first
    assert available(api, subnet) == initial - 4


def test_tokens_are_scoped_case_sensitive_and_validate_before_allocation(emulator):
    _, endpoint, _, api = open_emulator(emulator)
    _, subnet, groups = network(api)
    ids = set()
    for token in ['Token', 'token', 'T' * 64]:
        ids.add(api.create_network_interface(SubnetId=subnet, Groups=groups, ClientToken=token)['NetworkInterface']['NetworkInterfaceId'])
    initial = available(api, subnet)
    for token in ['', 'T' * 65, 'é']:
        error('InvalidParameterValue', api.create_network_interface, SubnetId=subnet, ClientToken=token)
    assert available(api, subnet) == initial
    for other in [client(endpoint, account='999999999999'), client(endpoint, account='test', region='eu-west-1')]:
        error('InvalidSubnetID.NotFound', other.create_network_interface, SubnetId=subnet, ClientToken='Token')
        _, own_subnet, _ = network(other)
        ids.add(other.create_network_interface(SubnetId=own_subnet, ClientToken='Token')['NetworkInterface']['NetworkInterfaceId'])
    assert len(ids) == 5


def test_explicit_address_retries_and_tokenless_calls(emulator):
    _, endpoint, _, api = open_emulator(emulator)
    _, subnet, groups = network(api)
    args = dict(SubnetId=subnet, Groups=groups, ClientToken='addresses', PrivateIpAddresses=[
        {'PrivateIpAddress': '10.110.0.5', 'Primary': True}, {'PrivateIpAddress': '10.110.0.6', 'Primary': False}])
    first = api.create_network_interface(**args)['NetworkInterface']
    assert api.create_network_interface(**dict(args, PrivateIpAddresses=args['PrivateIpAddresses'][::-1]))['NetworkInterface'] == first
    error('IdempotentParameterMismatch', api.create_network_interface, **dict(args, PrivateIpAddresses=[
        {'PrivateIpAddress': '10.110.0.7', 'Primary': True}, {'PrivateIpAddress': '10.110.0.6', 'Primary': False}]))
    # Botocore supplies a token automatically. Query the API directly to test omission.
    with requests.Session() as http:
        http.trust_env = False
        http.headers['Authorization'] = 'AWS4-HMAC-SHA256 Credential=test/19700101/us-east-1/ec2/aws4_request, SignedHeaders=host, Signature=local'
        form = {'Action': 'CreateNetworkInterface', 'Version': '2016-11-15', 'SubnetId': subnet}
        responses = [http.post(endpoint, data=form, timeout=5) for _ in range(2)]
    assert all(r.status_code == 200 and '<clientToken>' not in r.text for r in responses), [(r.status_code, r.text) for r in responses]
    assert len(api.describe_network_interfaces()['NetworkInterfaces']) == 3


def test_signing_fields_do_not_change_request_identity_or_enter_saved_state(emulator):
    from xml.etree import ElementTree
    _, endpoint, database, api = open_emulator(emulator)
    _, subnet, _ = network(api)
    with requests.Session() as http:
        http.trust_env = False
        http.headers['Authorization'] = 'AWS4-HMAC-SHA256 Credential=test/19700101/us-east-1/ec2/aws4_request, SignedHeaders=host, Signature=local'
        form = {'Action': 'CreateNetworkInterface', 'Version': '2016-11-15', 'SubnetId': subnet, 'ClientToken': 'transport'}
        ids = []
        for n in range(2):
            reply = http.post(endpoint, data=dict(form, Signature=f'not-stored-signature-{n}',
                SecurityToken=f'not-stored-session-{n}', Timestamp=str(n)), timeout=5)
            assert reply.status_code == 200, reply.text
            ids.append(ElementTree.fromstring(reply.content).find('.//{*}networkInterfaceId').text)
    assert ids[0] == ids[1]
    with sqlite3.connect(database) as db:
        request = db.execute('SELECT request FROM ec2_interface_requests WHERE token=?', ['transport']).fetchone()[0]
        assert 'not-stored-' not in request and 'Signature' not in request and 'SecurityToken' not in request
    assert len(api.describe_network_interfaces()['NetworkInterfaces']) == 1


def test_upgrade_preserves_existing_interfaces_and_allocation(emulator):
    import os
    import pytest
    old = os.environ.get('AWS_MOCK_EC2_PRE_INTERFACE_RETRY_BINARY')
    if not old: pytest.skip('Set the pre-idempotency binary for the upgrade check')
    process, endpoint, database = emulator(executable=old)
    api = client(endpoint, account='test')
    _, subnet, _ = network(api)
    first = api.create_network_interface(SubnetId=subnet)['NetworkInterface']
    before = available(api, subnet)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='ec2_interface_requests'").fetchone()
    process.terminate(); assert process.wait(timeout=20) == 0
    open_emulator(emulator)
    assert api.describe_network_interfaces()['NetworkInterfaces'] == [first]
    assert available(api, subnet) == before
    args = dict(SubnetId=subnet, ClientToken='after-upgrade')
    created = api.create_network_interface(**args)['NetworkInterface']
    assert created['NetworkInterfaceId'] != first['NetworkInterfaceId']
    assert api.create_network_interface(**args)['NetworkInterface'] == created
    assert available(api, subnet) == before - 1

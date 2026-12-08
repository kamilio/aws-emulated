"""ECS reserves listener routes and durably orders traffic changes at the ELB owner."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import socket
import uuid

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_elbv2 import free_port
from test_elbv2_autoscaling_ownership import rpc
from test_elbv2_network import echo, exact
from test_scheduler import execute, records
from test_sns import client


@pytest.fixture(params=['combined', 'independent'])
def stack(request, emulator, services):
    if request.param == 'combined':
        process, endpoint, database = emulator()
        ec2_endpoint = endpoint
        restart = emulator
    else:
        _, ec2_endpoint, _ = services('ec2')
        process, endpoint, database = services('elasticloadbalancing')
        restart = lambda: services('elasticloadbalancing')
    return process, endpoint, database, ec2_endpoint, restart


def setup(stack, kind='network', count=1):
    process, endpoint, database, ec2_endpoint, restart = stack
    api, ec2 = client(endpoint, 'elbv2'), client(ec2_endpoint, 'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.243.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.243.{i}.0/24',
                AvailabilityZone='us-east-1'+zone)['Subnet']['SubnetId'] for i, zone in enumerate('ab')]
    lb = api.create_load_balancer(Name='deployment', Type=kind, Subnets=subnets)['LoadBalancers'][0]
    bindings, listeners, groups = [], [], []
    for index in range(count):
        pair = [api.create_target_group(Name=f'group-{index}-{side}', Protocol='TCP' if kind == 'network' else 'HTTP',
                    Port=8080, VpcId=vpc, TargetType='ip')['TargetGroups'][0]['TargetGroupArn'] for side in ['blue', 'green']]
        routes = [api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Port=free_port(),
                    Protocol='TCP' if kind == 'network' else 'HTTP', DefaultActions=[{'Type': 'forward', 'TargetGroupArn': pair[0]}])['Listeners'][0]
                    for _ in range(2)]
        groups.extend(pair); listeners.extend(routes)
        bindings.append(dict(targetGroupArn=pair[0], containerName='web', containerPort=8080,
            advancedConfiguration=dict(alternateTargetGroupArn=pair[1], productionListenerRule=routes[0]['ListenerArn'],
                testListenerRule=routes[1]['ListenerArn'], roleArn='arn:aws:iam::000000000000:role/deployment')))
    reference = dict(owner='arn:aws:ecs:us-east-1:000000000000:service/app/web', token=uuid.uuid4().hex,
                     groups=groups, vpc=vpc, bindings=bindings)
    def call(action, data):
        response = rpc(api.meta.endpoint_url, action, data)
        assert response.status_code == 200, response.text
        return response.json()
    def reboot():
        process.kill(); process.wait(timeout=15)
        _, new_endpoint, _ = restart()
        assert new_endpoint == api.meta.endpoint_url
    return api, lb, reference, listeners, call, reboot


def traffic(reference, sequence=1, **changes):
    return dict(dict(owner=reference['owner'], token=reference['token'], sequence=sequence,
                     alternate=True, test=True, weight=50), **changes)


def weights(api, listener):
    return {g['TargetGroupArn']: g['Weight'] for g in api.describe_listeners(ListenerArns=[listener])['Listeners'][0]
            ['DefaultActions'][0]['ForwardConfig']['TargetGroups']}


def test_traffic_replay_restart_atomic_failure_and_owner_fencing(stack):
    api, _, ref, listeners, call, reboot = setup(stack, count=2)
    database = stack[2]
    call('AcquireEcsTargets', ref)
    before = api.describe_listeners()['Listeners']
    execute(database, "CREATE TRIGGER fail_traffic BEFORE INSERT ON elbv2_ecs_traffic BEGIN SELECT RAISE(FAIL,'receipt failed'); END")
    update = traffic(ref)
    assert rpc(api.meta.endpoint_url, 'ApplyEcsDeploymentTraffic', update).status_code >= 400
    assert api.describe_listeners()['Listeners'] == before
    assert not records(database, 'SELECT request FROM elbv2_ecs_traffic')
    execute(database, 'DROP TRIGGER fail_traffic')
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda _: call('ApplyEcsDeploymentTraffic', update), range(8)))
    for index in range(2):
        pair = ref['groups'][index*2:index*2+2]
        assert weights(api, listeners[index*2]['ListenerArn']) == dict(zip(pair, [950, 50]))
        assert weights(api, listeners[index*2+1]['ListenerArn']) == dict(zip(pair, [0, 1]))
    reboot()
    call('ApplyEcsDeploymentTraffic', update)
    for bad in [dict(update, weight=20), dict(update, sequence=0), dict(update, sequence=2, weight=1001),
                dict(update, sequence=True), dict(update, token=uuid.uuid4().hex),
                dict(update, owner=ref['owner']+'-other')]:
        assert rpc(api.meta.endpoint_url, 'ApplyEcsDeploymentTraffic', bad).status_code == 400
    assert records(database, 'SELECT sequence FROM elbv2_ecs_traffic WHERE active=1') == [(1,)]
    call('ApplyEcsDeploymentTraffic', traffic(ref, sequence=2, weight=1000))
    assert rpc(api.meta.endpoint_url, 'ApplyEcsDeploymentTraffic', update).json()['__type'] == 'ConflictException'
    second = dict(ref, token=uuid.uuid4().hex)
    call('AcquireEcsTargets', second)
    assert rpc(api.meta.endpoint_url, 'ApplyEcsDeploymentTraffic', traffic(second, sequence=2)).json()['__type'] == 'ConflictException'
    call('ApplyEcsDeploymentTraffic', traffic(second, sequence=3, weight=0, test=False))
    assert rpc(api.meta.endpoint_url, 'ApplyEcsDeploymentTraffic', traffic(ref, sequence=100)).json()['__type'] == 'ConflictException'
    call('ReleaseEcsTargets', second)
    # A new lifetime may restart numbering, but an older unreleased token stays fenced.
    third = dict(ref, token=uuid.uuid4().hex)
    call('AcquireEcsTargets', third)
    call('ApplyEcsDeploymentTraffic', traffic(third, weight=1000, alternate=False))
    assert rpc(api.meta.endpoint_url, 'ApplyEcsDeploymentTraffic', traffic(ref, sequence=101)).json()['__type'] == 'ConflictException'
    for index in range(2):
        pair = ref['groups'][index*2:index*2+2]
        assert weights(api, listeners[index*2]['ListenerArn']) == dict(zip(pair, [1, 0]))


def test_binding_validation_reservations_and_atomic_multi_route_updates(stack):
    api, lb, ref, listeners, call, _ = setup(stack, count=2)
    other_group = api.create_target_group(Name='unreserved', Protocol='TCP', Port=8080,
        TargetType='ip', VpcId=ref['vpc'])['TargetGroups'][0]['TargetGroupArn']
    changes = []
    for groups in [ref['groups'][:-1], ref['groups']+[other_group], ref['groups']+[ref['groups'][0]]]:
        changes.append(dict(ref, groups=groups))
    for field, value in [('roleArn', 'arn:aws:iam::000000000000:role/'),
                         ('roleArn', 'arn:aws:iam::111111111111:role/deployment'),
                         ('testListenerRule', listeners[0]['ListenerArn']),
                         ('alternateTargetGroupArn', ref['groups'][0]), ('ignored', 'unknown')]:
        bad = deepcopy(ref); bad['bindings'][0]['advancedConfiguration'][field] = value
        changes.append(bad)
    for bad in changes:
        assert rpc(api.meta.endpoint_url, 'AcquireEcsTargets', dict(bad, token=uuid.uuid4().hex)).status_code == 400
    assert not records(stack[2], 'SELECT token FROM elbv2_ecs_references')
    call('AcquireEcsTargets', ref)
    with pytest.raises(ClientError, match='ResourceInUse'):
        api.delete_target_group(TargetGroupArn=ref['groups'][1])
    other = dict(ref, token=uuid.uuid4().hex, owner=ref['owner']+'-other')
    assert rpc(api.meta.endpoint_url, 'AcquireEcsTargets', other).json()['__type'] == 'ResourceInUse'
    # An external edit to the final route must prevent all earlier route changes.
    api.modify_listener(ListenerArn=listeners[-1]['ListenerArn'], DefaultActions=[{'Type':'forward','TargetGroupArn':other_group}])
    before = api.describe_listeners()['Listeners']
    assert rpc(api.meta.endpoint_url, 'ApplyEcsDeploymentTraffic', traffic(ref)).status_code == 400
    assert api.describe_listeners()['Listeners'] == before
    api.modify_listener(ListenerArn=listeners[-1]['ListenerArn'], DefaultActions=[{'Type':'forward','TargetGroupArn':ref['groups'][2]}])
    call('ReleaseEcsTargets', ref)
    call('AcquireEcsTargets', other)
    call('ApplyEcsDeploymentTraffic', traffic(other))


def test_alb_rule_default_mirroring_and_alias_conflicts(stack):
    api, _, ref, listeners, call, _ = setup(stack, kind='application')
    default = api.describe_rules(ListenerArn=listeners[0]['ListenerArn'])['Rules'][0]
    bad = deepcopy(ref)
    bad['bindings'][0]['advancedConfiguration']['testListenerRule'] = default['RuleArn']
    assert rpc(api.meta.endpoint_url, 'AcquireEcsTargets', bad).status_code == 400
    # Drive the production default by its rule ARN and a conditional test route.
    rule = api.create_rule(ListenerArn=listeners[1]['ListenerArn'], Priority=7,
        Conditions=[{'Field':'path-pattern','Values':['/canary/*']}],
        Actions=[{'Type':'forward','TargetGroupArn':ref['groups'][0]}])['Rules'][0]
    ref['bindings'][0]['advancedConfiguration'].update(productionListenerRule=default['RuleArn'], testListenerRule=rule['RuleArn'])
    call('AcquireEcsTargets', ref)
    alias = deepcopy(ref)
    alias.update(owner=ref['owner']+'-alias', token=uuid.uuid4().hex)
    alias['bindings'][0]['advancedConfiguration']['productionListenerRule'] = listeners[0]['ListenerArn']
    assert rpc(api.meta.endpoint_url, 'AcquireEcsTargets', alias).json()['__type'] == 'ResourceInUse'
    call('ApplyEcsDeploymentTraffic', traffic(ref, weight=1))
    saved = api.describe_rules(RuleArns=[default['RuleArn']])['Rules'][0]
    assert saved['Actions'] == api.describe_listeners(ListenerArns=[listeners[0]['ListenerArn']])['Listeners'][0]['DefaultActions']
    assert weights(api, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [999, 1]))
    saved = api.describe_rules(RuleArns=[rule['RuleArn']])['Rules'][0]
    assert saved['Conditions'] == rule['Conditions'] and saved['Priority'] == rule['Priority']
    assert saved['Actions'][0]['ForwardConfig']['TargetGroups'][1]['Weight'] == 1
    assert api.describe_listeners(ListenerArns=[listeners[1]['ListenerArn']])['Listeners'][0]['DefaultActions'] == listeners[1]['DefaultActions']


def test_real_connections_preserve_streams_during_forward_shift_and_rollback(stack):
    api, lb, ref, listeners, call, _ = setup(stack)
    call('AcquireEcsTargets', ref)
    with echo(b'A') as (first, _), echo(b'B') as (second, _):
        for group, port in zip(ref['groups'], [first, second]):
            api.register_targets(TargetGroupArn=group, Targets=[{'Id':'127.0.0.1','Port':port}])
        def connect(index=0):
            return socket.create_connection((lb['DNSName'], listeners[index]['Port']), timeout=5)
        def label(index=0):
            with connect(index) as stream: return exact(stream, 1)
        assert label() == b'A'
        with connect() as existing:
            assert exact(existing, 1) == b'A'
            call('ApplyEcsDeploymentTraffic', traffic(ref, weight=0))
            assert {label() for _ in range(10)} == {b'A'}
            assert {label(1) for _ in range(10)} == {b'B'}
            call('ApplyEcsDeploymentTraffic', traffic(ref, sequence=2, weight=1000))
            assert {label() for _ in range(10)} == {b'B'}
            existing.sendall(b'live stream'); assert exact(existing, 11) == b'live stream'
            call('ApplyEcsDeploymentTraffic', traffic(ref, sequence=3, weight=0, test=False))
            assert {label() for _ in range(10)} == {b'A'}
            assert {label(1) for _ in range(10)} == {b'A'}


def test_five_bindings_optional_test_routes_and_deleted_other_routes(stack):
    api, lb, ref, listeners, call, _ = setup(stack, count=5)
    for binding in ref['bindings']:
        del binding['advancedConfiguration']['testListenerRule']
    call('AcquireEcsTargets', ref)
    call('ApplyEcsDeploymentTraffic', traffic(ref, weight=999))
    for i in range(5):
        assert weights(api, listeners[i*2]['ListenerArn']) == dict(zip(ref['groups'][i*2:i*2+2], [1, 999]))
    other = deepcopy(ref)
    other.update(owner=ref['owner']+'-unrelated', token=uuid.uuid4().hex)
    # The old service's removed routes cannot poison unrelated references.
    for i, binding in enumerate(other['bindings']):
        api.delete_listener(ListenerArn=listeners[i*2]['ListenerArn'])
        binding['advancedConfiguration']['productionListenerRule'] = listeners[i*2+1]['ListenerArn']
    call('AcquireEcsTargets', other)
    call('ApplyEcsDeploymentTraffic', traffic(other, weight=0))
    assert rpc(api.meta.endpoint_url, 'ApplyEcsDeploymentTraffic', traffic(ref, sequence=2)).status_code == 400

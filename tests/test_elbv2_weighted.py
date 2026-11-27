import copy
import sqlite3
from collections import Counter

import pytest
import requests

from test_autoscaling import wait_for
from test_elbv2 import backend, client, free_port, network
from test_instances import ec2_client
from test_launch_templates import error


def action(groups, weights, sticky=None):
    config = {'TargetGroups': [{'TargetGroupArn': group, **({'Weight': weight} if weight is not None else {})} for group, weight in zip(groups, weights)]}
    if sticky is not None:
        config['TargetGroupStickinessConfig'] = sticky
    return [{'Type': 'forward', 'ForwardConfig': config}]


@pytest.fixture
def weighted(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnets = network(ec2)
    lb = api.create_load_balancer(Name='weighted', Subnets=subnets)['LoadBalancers'][0]
    groups = [api.create_target_group(Name='weighted-' + label, Protocol='HTTP', Port=8080, VpcId=vpc, TargetType='ip', HealthCheckPath='/health', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn'] for label in ['blue', 'green', 'empty']]
    args = dict(LoadBalancerArn=lb['LoadBalancerArn'], Protocol='HTTP', Port=free_port(), DefaultActions=action(groups, [1, 3, 0]))
    listener = api.create_listener(**args)['Listeners'][0]
    session = requests.Session(); session.trust_env = False
    with backend('blue') as (blue, state), backend('green') as (green, _):
        for group, port in zip(groups, [blue, green]):
            api.register_targets(TargetGroupArn=group, Targets=[{'Id': '127.0.0.1', 'Port': port}])
        yield dict(process=process, endpoint=endpoint, database=database, api=api, ec2=ec2, vpc=vpc, subnets=subnets, lb=lb, groups=groups, args=args, listener=listener, session=session, url=f'http://{lb["DNSName"]}:{args["Port"]}', blue=state)
    session.close()


def test_weights_health_zero_empty_rules_and_restart(weighted, emulator):
    w = weighted; api = w['api']; groups = w['groups']; lid = w['listener']['ListenerArn']
    def get(): return w['session'].get(w['url'], timeout=5)
    def update(weights): api.modify_listener(ListenerArn=lid, DefaultActions=action(groups, weights))
    for group in groups:
        assert api.describe_target_groups(TargetGroupArns=[group])['TargetGroups'][0]['LoadBalancerArns'] == [w['lb']['LoadBalancerArn']]
        error('ResourceInUse', api.delete_target_group, TargetGroupArn=group)
    for group in groups[:2]:
        wait_for(lambda: api.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'], lambda rows: rows[0]['TargetHealth']['State'] == 'healthy')
    counts = Counter(get().json()['backend'] for _ in range(240))
    assert 25 < counts['blue'] < 100 and sum(counts.values()) == 240, counts
    update([0, 999, 0])
    assert {get().json()['backend'] for _ in range(15)} == {'green'}
    update([0, 0, 1]); assert get().status_code == 503  # Empty group does not fail over.
    update([0, 0, 0]); assert get().status_code == 503
    w['blue']['healthy'] = False
    wait_for(lambda: api.describe_target_health(TargetGroupArn=groups[0])['TargetHealthDescriptions'], lambda rows: rows[0]['TargetHealth']['State'] == 'unhealthy', timeout=25)
    update([1, 0, 0]); assert get().json()['backend'] == 'blue'  # Fail open inside the selected group.
    rule = api.create_rule(ListenerArn=lid, Priority=1, Conditions=[{'Field': 'path-pattern', 'Values': ['/green']}], Actions=action(groups, [0, None, 0]))['Rules'][0]
    assert rule['Actions'][0]['ForwardConfig']['TargetGroups'][1]['Weight'] == 1
    assert w['session'].get(w['url'] + '/green', timeout=5).json()['backend'] == 'green'
    w['process'].kill(); w['process'].wait(timeout=10); emulator()
    assert get().json()['backend'] == 'blue'
    assert w['session'].get(w['url'] + '/green', timeout=5).json()['backend'] == 'green'
    api.modify_rule(RuleArn=rule['RuleArn'], Actions=action(groups, [0, 0, 1]))
    assert w['session'].get(w['url'] + '/green', timeout=5).status_code == 503
    api.delete_listener(ListenerArn=lid)
    for group in groups:
        assert api.describe_target_groups(TargetGroupArns=[group])['TargetGroups'][0]['LoadBalancerArns'] == []
        api.delete_target_group(TargetGroupArn=group)
    api.delete_load_balancer(LoadBalancerArn=w['lb']['LoadBalancerArn'])
    for subnet in w['subnets']: w['ec2'].delete_subnet(SubnetId=subnet)
    w['ec2'].delete_vpc(VpcId=w['vpc'])


def test_weight_validation_idempotency_and_transaction_rollback(weighted):
    w = weighted; api = w['api']; groups = w['groups']; lid = w['listener']['ListenerArn']
    assert api.create_listener(**w['args'])['Listeners'] == [w['listener']]
    reversed_args = copy.deepcopy(w['args'])
    reversed_args['DefaultActions'][0]['ForwardConfig']['TargetGroups'].reverse()
    assert api.create_listener(**reversed_args)['Listeners'] == [w['listener']]
    error('DuplicateListener', api.create_listener, **{**w['args'], 'DefaultActions': action(groups, [3, 1, 0])})
    invalid = [action(groups, [1000, 1, 0]), action([groups[0]] * 2, [1, 1]), action([], []), action(groups * 2, [1] * 6), [{**action(groups, [1, 1, 1])[0], 'TargetGroupArn': groups[0]}]]
    for actions in invalid:
        error('ValidationError', api.modify_listener, ListenerArn=lid, DefaultActions=actions)
        assert api.describe_listeners(ListenerArns=[lid])['Listeners'] == [w['listener']]
    error('TargetGroupNotFound', api.modify_listener, ListenerArn=lid, DefaultActions=action([groups[0], groups[1].replace('us-east-1', 'eu-west-1')], [1, 0]))
    other_vpc = w['ec2'].create_vpc(CidrBlock='10.90.0.0/16')['Vpc']['VpcId']
    other = api.create_target_group(Name='other-vpc', Protocol='HTTP', Port=8080, VpcId=other_vpc, TargetType='ip')['TargetGroups'][0]['TargetGroupArn']
    error('ValidationError', api.modify_listener, ListenerArn=lid, DefaultActions=action([groups[0], other], [1, 0]))
    with sqlite3.connect(w['database']) as db:
        db.execute("CREATE TRIGGER fail_rule_update BEFORE UPDATE ON elbv2_resources WHEN NEW.kind='rule' BEGIN SELECT RAISE(ABORT,'rule fault'); END")
    error('InternalError', api.modify_listener, ListenerArn=lid, DefaultActions=action(groups, [0, 1, 0]))
    assert api.describe_listeners(ListenerArns=[lid])['Listeners'] == [w['listener']]
    assert api.describe_rules(ListenerArn=lid)['Rules'][0]['Actions'] == w['listener']['DefaultActions']
    with sqlite3.connect(w['database']) as db: db.execute('DROP TRIGGER fail_rule_update')
    network_lb = api.create_load_balancer(Name='network-weighted', Subnets=w['subnets'], Type='network')['LoadBalancers'][0]
    tcp = api.create_target_group(Name='tcp-weighted', Protocol='TCP', Port=8080, VpcId=w['vpc'], TargetType='ip')['TargetGroups'][0]['TargetGroupArn']
    error('NotImplemented', api.create_listener, LoadBalancerArn=network_lb['LoadBalancerArn'], Port=free_port(), Protocol='TCP', DefaultActions=action([tcp], [0]))
    error('ValidationError', api.modify_listener, ListenerArn=lid, DefaultActions=action([groups[0], tcp], [1, 0]))


def test_weighted_metric_attribution_and_idle_zeroes(weighted):
    from test_elbv2_metrics import cloudwatch, close_minute, dimensions, total
    w = weighted; api = w['api']; groups = w['groups']; lid = w['listener']['ListenerArn']
    cw = cloudwatch(w['endpoint'])
    def pending_groups():
        with sqlite3.connect(w['database']) as db:
            return {row[0] for row in db.execute('SELECT DISTINCT target_group FROM elbv2_request_counts')}
    wait_for(pending_groups, lambda value: value == set(groups))
    api.modify_listener(ListenerArn=lid, DefaultActions=action(groups, [0, 1, 0]))
    for _ in range(5): assert w['session'].get(w['url'], timeout=5).json()['backend'] == 'green'
    close_minute(w['database'])
    wait_for(lambda: total(cw, dimensions(w['lb'], groups[1])), lambda value: value == 5)
    assert total(cw, dimensions(w['lb'], groups[0])) == 0
    assert total(cw, dimensions(w['lb'], groups[2])) == 0

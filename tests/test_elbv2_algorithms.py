import sqlite3
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

from test_elbv2_stickiness import targets, weighted, attrs, enable
from test_elbv2 import free_port
from test_autoscaling import wait_for
from test_launch_templates import error


def fetch(w, path='', url=None, cookie=None):
    with requests.Session() as session:
        session.trust_env = False
        return session.get((url or w['url']) + path, headers={'Cookie': cookie} if cookie else {}, timeout=15)


def held(w):
    w['blue']['entered'] = threading.Event(); w['blue']['release'] = threading.Event()


def route(w, algorithm):
    return attrs(w, **{'load_balancing.algorithm.type': algorithm})


def test_least_outstanding_spans_listeners_but_isolates_groups_and_balancers(targets):
    w = targets; api = w['api']; route(w, 'least_outstanding_requests'); held(w)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, w, '/slow')
        try:
            assert w['blue']['entered'].wait(5)
            assert {fetch(w).json()['backend'] for _ in range(12)} == {'green'}
            port = free_port()
            api.create_listener(LoadBalancerArn=w['lb']['LoadBalancerArn'], Port=port, Protocol='HTTP', DefaultActions=[{'Type': 'forward', 'TargetGroupArn': w['group']}])
            other_url = f'http://{w["lb"]["DNSName"]}:{port}'
            assert {fetch(w, url=other_url).json()['backend'] for _ in range(4)} == {'green'}
            # Register the same two backends in another group on the same LB.
            green = api.describe_target_health(TargetGroupArn=w['groups'][1])['TargetHealthDescriptions'][0]['Target']
            blue = next(row['Target'] for row in api.describe_target_health(TargetGroupArn=w['group'])['TargetHealthDescriptions'] if row['Target'] != green)
            api.register_targets(TargetGroupArn=w['groups'][1], Targets=[blue])
            api.modify_target_group_attributes(TargetGroupArn=w['groups'][1], Attributes=[{'Key': 'load_balancing.algorithm.type', 'Value': 'least_outstanding_requests'}])
            api.create_rule(ListenerArn=w['listener']['ListenerArn'], Priority=1, Conditions=[{'Field': 'path-pattern', 'Values': ['/other']}], Actions=[{'Type': 'forward', 'TargetGroupArn': w['groups'][1]}])
            wait_for(lambda: api.describe_target_health(TargetGroupArn=w['groups'][1])['TargetHealthDescriptions'], lambda rows: all(r['TargetHealth']['State'] == 'healthy' for r in rows))
            assert {fetch(w, '/other').json()['backend'] for _ in range(4)} == {'blue', 'green'}
            lb = api.create_load_balancer(Name='independent-load', Subnets=w['subnets'])['LoadBalancers'][0]
            port = free_port()
            api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Port=port, Protocol='HTTP', DefaultActions=[{'Type': 'forward', 'TargetGroupArn': w['group']}])
            assert {fetch(w, url=f'http://{lb["DNSName"]}:{port}').json()['backend'] for _ in range(4)} == {'blue', 'green'}
        finally: w['blue']['release'].set()
        assert pending.result(timeout=5).json()['backend'] == 'blue'
    assert {fetch(w).json()['backend'] for _ in range(4)} == {'blue', 'green'}


def test_algorithm_change_counts_existing_requests_and_sticky_pins(targets):
    w = targets; held(w)
    # A request started under round robin still counts after changing algorithm.
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, w, '/slow')
        try:
            assert w['blue']['entered'].wait(5)
            route(w, 'least_outstanding_requests')
            assert {fetch(w).json()['backend'] for _ in range(4)} == {'green'}
        finally: w['blue']['release'].set()
        pending.result(timeout=5)
    enable(w)
    first = fetch(w)
    if first.json()['backend'] != 'blue': first = fetch(w)
    cookie = 'AWSALB=' + first.cookies['AWSALB']; held(w)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, w, '/slow', cookie=cookie)
        try:
            assert w['blue']['entered'].wait(5)
            assert fetch(w, cookie=cookie).json()['backend'] == 'blue'
            assert {fetch(w).json()['backend'] for _ in range(4)} == {'green'}
        finally: w['blue']['release'].set()
        pending.result(timeout=5)
    assert {fetch(w).json()['backend'] for _ in range(4)} == {'blue', 'green'}


def test_timeout_and_listener_cancellation_release_request_counts(targets):
    w = targets; api = w['api']; route(w, 'least_outstanding_requests'); held(w)
    api.modify_load_balancer_attributes(LoadBalancerArn=w['lb']['LoadBalancerArn'], Attributes=[{'Key': 'idle_timeout.timeout_seconds', 'Value': '1'}])
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, w, '/slow')
        try:
            assert w['blue']['entered'].wait(5)
            assert pending.result(timeout=5).status_code == 504
        finally: w['blue']['release'].set()
    assert {fetch(w).json()['backend'] for _ in range(4)} == {'blue', 'green'}
    api.modify_load_balancer_attributes(LoadBalancerArn=w['lb']['LoadBalancerArn'], Attributes=[{'Key': 'idle_timeout.timeout_seconds', 'Value': '60'}])
    # Close a listener with a backend request pending, then create a new one.
    held(w)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, w, '/slow')
        try:
            # Round-robin ties may start on green; advance once to start on blue.
            if not w['blue']['entered'].wait(.2):
                assert pending.result(timeout=2).json()['backend'] == 'green'
                pending = pool.submit(fetch, w, '/slow')
            assert w['blue']['entered'].wait(5)
            api.delete_listener(ListenerArn=w['listener']['ListenerArn'])
            with pytest.raises(requests.RequestException): pending.result(timeout=5)
            api.create_listener(LoadBalancerArn=w['lb']['LoadBalancerArn'], Port=w['args']['Port'], Protocol='HTTP', DefaultActions=[{'Type': 'forward', 'TargetGroupArn': w['group']}])
            assert {fetch(w).json()['backend'] for _ in range(4)} == {'blue', 'green'}
        finally: w['blue']['release'].set()


def test_random_routing_health_restart_validation_and_rollback(targets, emulator):
    w = targets; api = w['api']; route(w, 'weighted_random')
    choices = [fetch(w).json()['backend'] for _ in range(160)]
    counts = Counter(choices); assert 40 < counts['blue'] < 120, counts
    assert any(a == b for a, b in zip(choices, choices[1:]))  # Not round robin.
    before = api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes']
    error('ValidationError', attrs, w=w, **{'stickiness.enabled': True})
    error('NotImplemented', attrs, w=w, **{'slow_start.duration_seconds': 30})
    error('NotImplemented', attrs, w=w, **{'load_balancing.algorithm.anomaly_mitigation': 'on'})
    assert api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes'] == before
    w['blue']['healthy'] = False
    health = lambda: api.describe_target_health(TargetGroupArn=w['group'])['TargetHealthDescriptions']
    wait_for(health, lambda rows: any(r['TargetHealth']['State'] == 'unhealthy' for r in rows), timeout=25)
    assert {fetch(w).json()['backend'] for _ in range(8)} == {'green'}
    w['process'].kill(); w['process'].wait(timeout=10); emulator()
    assert api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes'] == before
    assert fetch(w).json()['backend'] == 'green'
    with sqlite3.connect(w['database']) as db:
        db.execute("CREATE TRIGGER fail_algorithm BEFORE UPDATE ON elbv2_resources WHEN NEW.kind='targetgroup' BEGIN SELECT RAISE(ABORT,'algorithm fault'); END")
    error('InternalError', route, w=w, algorithm='round_robin')
    assert api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes'] == before
    with sqlite3.connect(w['database']) as db: db.execute('DROP TRIGGER fail_algorithm')
    # An atomic switch away from random may enable stickiness in the same update.
    attrs(w, **{'load_balancing.algorithm.type': 'least_outstanding_requests', 'stickiness.enabled': True})
    error('ValidationError', route, w=w, algorithm='weighted_random')


@pytest.mark.parametrize('timeout', [False, True])
def test_response_body_remains_outstanding_until_completion_or_failure(targets, timeout):
    w = targets; api = w['api']; route(w, 'least_outstanding_requests')
    if timeout:
        api.modify_load_balancer_attributes(LoadBalancerArn=w['lb']['LoadBalancerArn'], Attributes=[{'Key': 'idle_timeout.timeout_seconds', 'Value': '1'}])
    w['blue']['headers_done'] = threading.Event(); w['blue']['body_release'] = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, w, '/slow-body')
        try:
            assert w['blue']['headers_done'].wait(5)
            assert fetch(w).json()['backend'] == 'green'
            if timeout: assert pending.result(timeout=5).status_code == 502
        finally: w['blue']['body_release'].set()
        if not timeout: assert pending.result(timeout=5).json()['backend'] == 'blue'
    assert {fetch(w).json()['backend'] for _ in range(4)} == {'blue', 'green'}


def test_simultaneous_requests_reserve_balanced_targets_atomically(targets):
    import queue
    w = targets; route(w, 'least_outstanding_requests')
    for label in ['blue', 'green']:
        w[label]['entered'] = threading.Event(); w[label]['release'] = threading.Event(); w[label]['started'] = queue.SimpleQueue()
    with ThreadPoolExecutor(max_workers=16) as pool:
        pending = [pool.submit(fetch, w, '/slow') for _ in range(16)]
        try:
            wait_for(lambda: sum(w[label]['started'].qsize() for label in ['blue', 'green']), lambda count: count == 16, timeout=8)
            assert [w[label]['started'].qsize() for label in ['blue', 'green']] == [8, 8]
        finally:
            for label in ['blue', 'green']: w[label]['release'].set()
        assert Counter(request.result(timeout=5).json()['backend'] for request in pending) == {'blue': 8, 'green': 8}
    assert {fetch(w).json()['backend'] for _ in range(4)} == {'blue', 'green'}


@pytest.mark.parametrize('algorithm', ['round_robin', 'least_outstanding_requests'])
def test_alternating_rule_groups_do_not_share_round_robin_position(targets, algorithm):
    w = targets; api = w['api']; route(w, algorithm)
    green = api.describe_target_health(TargetGroupArn=w['groups'][1])['TargetHealthDescriptions'][0]['Target']
    blue = next(row['Target'] for row in api.describe_target_health(TargetGroupArn=w['group'])['TargetHealthDescriptions'] if row['Target'] != green)
    api.register_targets(TargetGroupArn=w['groups'][1], Targets=[blue])
    api.modify_target_group_attributes(TargetGroupArn=w['groups'][1], Attributes=[{'Key': 'load_balancing.algorithm.type', 'Value': algorithm}])
    api.create_rule(ListenerArn=w['listener']['ListenerArn'], Priority=1, Conditions=[{'Field': 'path-pattern', 'Values': ['/other']}], Actions=[{'Type': 'forward', 'TargetGroupArn': w['groups'][1]}])
    wait_for(lambda: api.describe_target_health(TargetGroupArn=w['groups'][1])['TargetHealthDescriptions'], lambda rows: all(r['TargetHealth']['State'] == 'healthy' for r in rows))
    actual = {'': [], '/other': []}
    for _ in range(4):
        for path in actual: actual[path].append(fetch(w, path).json()['backend'])
    assert all(Counter(values) == {'blue': 2, 'green': 2} for values in actual.values()), actual


def test_http2_listener_uses_shared_outstanding_counts(targets):
    import json
    from test_elbv2_tls import certificate, material, acm_client, http2_request, POLICY
    w = targets; api = w['api']; route(w, 'least_outstanding_requests'); held(w)
    root = certificate('algorithm root', ca=True); pair = certificate(issuer=root)
    acm = acm_client(w['endpoint']); certificate_arn = acm.import_certificate(**material(pair, [root]))['CertificateArn']
    port = free_port()
    listener = api.create_listener(LoadBalancerArn=w['lb']['LoadBalancerArn'], Port=port, Protocol='HTTPS', Certificates=[{'CertificateArn': certificate_arn}], SslPolicy=POLICY, DefaultActions=[{'Type': 'forward', 'TargetGroupArn': w['group']}])['Listeners'][0]
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, w, '/slow')
        try:
            assert w['blue']['entered'].wait(5)
            assert json.loads(http2_request(w['lb']['DNSName'], port, root))['backend'] == 'green'
        finally: w['blue']['release'].set()
        assert pending.result(timeout=5).json()['backend'] == 'blue'
    api.delete_listener(ListenerArn=listener['ListenerArn']); acm.delete_certificate(CertificateArn=certificate_arn)


def test_algorithm_module_switch_preserves_policy_and_resets_active_requests(targets, emulator):
    import os
    ec2 = os.environ.get('AWS_MOCK_EC2_ONLY_BINARY'); elb = os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if not ec2 or not elb: pytest.skip('Set standalone EC2 and ELBv2 binaries')
    w = targets; api = w['api']; route(w, 'least_outstanding_requests'); held(w)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(fetch, w, '/slow')
        try:
            assert w['blue']['entered'].wait(5)
            w['process'].kill(); w['process'].wait(timeout=10)
            with pytest.raises(requests.RequestException): pending.result(timeout=5)
        finally: w['blue']['release'].set()
    process, _, _ = emulator(executable=ec2)
    error('NotImplemented', api.describe_load_balancers)
    error('DependencyViolation', w['ec2'].delete_subnet, SubnetId=w['subnets'][0])
    process.kill(); process.wait(timeout=10); emulator(executable=elb)
    settings = {a['Key']: a['Value'] for a in api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes']}
    assert settings['load_balancing.algorithm.type'] == 'least_outstanding_requests'
    assert {fetch(w).json()['backend'] for _ in range(4)} == {'blue', 'green'}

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
    with backend('blue') as (blue, state), backend('green') as (green, green_state):
        for group, port in zip(groups, [blue, green]):
            api.register_targets(TargetGroupArn=group, Targets=[{'Id': '127.0.0.1', 'Port': port}])
        yield dict(process=process, endpoint=endpoint, database=database, api=api, ec2=ec2, vpc=vpc, subnets=subnets, lb=lb, groups=groups, args=args, listener=listener, session=session, url=f'http://{lb["DNSName"]}:{args["Port"]}', blue=state, green=green_state)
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
    zero = api.create_listener(LoadBalancerArn=network_lb['LoadBalancerArn'], Port=free_port(), Protocol='TCP', DefaultActions=action([tcp], [0]))['Listeners'][0]
    assert zero['DefaultActions'][0]['ForwardConfig']['TargetGroups'][0]['Weight'] == 0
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


def test_sticky_groups_cors_scope_changes_and_restart(weighted, emulator):
    w = weighted; api = w['api']; groups = w['groups']; lid = w['listener']['ListenerArn']
    sticky = {'Enabled': True, 'DurationSeconds': 120}
    def update(weights, config=sticky, selected=groups):
        return api.modify_listener(ListenerArn=lid, DefaultActions=action(selected, weights, config))
    def call(cookie=None, path='', url=None, origin=False):
        w['session'].cookies.clear()
        headers = {'Cookie': cookie} if cookie else {}
        if origin: headers['Origin'] = 'https://example.test'
        return w['session'].get((url or w['url']) + path, headers=headers, timeout=5)
    updated = update([1, 0, 0])['Listeners'][0]
    assert api.create_listener(**{**w['args'], 'DefaultActions': action(groups, [1, 0, 0], sticky)})['Listeners'] == [updated]
    error('DuplicateListener', api.create_listener, **{**w['args'], 'DefaultActions': action(groups, [1, 0, 0], {'Enabled': True, 'DurationSeconds': 121})})
    blue = call(origin=True); assert blue.json()['backend'] == 'blue'
    blue_token = blue.cookies['AWSALBTG']; assert blue.cookies['AWSALBTGCORS'] == blue_token
    cookies = blue.raw.headers.getlist('Set-Cookie')
    assert cookies[:2] == ['a=one', 'b=two'] and len(cookies) == 4
    assert 'Max-Age=120' in cookies[2] and 'Expires=' in cookies[2] and 'Path=/' in cookies[2]
    assert cookies[3].endswith('; SameSite=None; Secure') and groups[0] not in cookies[2]
    update([0, 1, 0])
    green = call(); assert green.json()['backend'] == 'green'
    green_token = green.cookies['AWSALBTG']; assert 'AWSALBTGCORS' not in green.cookies
    blue_cookie = 'AWSALBTG=' + blue_token
    assert call(blue_cookie).json()['backend'] == 'blue'  # Existing sessions survive weight zero.
    both = f'AWSALBTG={green_token}; AWSALBTGCORS={blue_token}'
    assert call(both).json()['backend'] == 'blue'
    assert call(blue_cookie + '; AWSALBTGCORS=forged').json()['backend'] == 'green'
    assert call('AWSALBTG=' + blue_token[:-1] + ('0' if blue_token[-1] != '0' else '1')).json()['backend'] == 'green'
    assert call('AWSALBTG=%' + blue_token).json()['backend'] == 'green'
    api.create_rule(ListenerArn=lid, Priority=1, Conditions=[{'Field': 'path-pattern', 'Values': ['/other']}], Actions=action(groups, [0, 1, 0], sticky))
    assert call(blue_cookie, '/other').json()['backend'] == 'blue'
    second = api.create_load_balancer(Name='sticky-other-lb', Subnets=w['subnets'])['LoadBalancers'][0]
    second_port = free_port()
    api.create_listener(LoadBalancerArn=second['LoadBalancerArn'], Port=second_port, Protocol='HTTP', DefaultActions=action(groups, [0, 1, 0], sticky))
    assert call(blue_cookie, url=f'http://{second["DNSName"]}:{second_port}').json()['backend'] == 'green'
    w['process'].kill(); w['process'].wait(timeout=10); emulator()
    assert call(blue_cookie).json()['backend'] == 'blue'
    # Disabling stickiness ignores a pin and emits no group cookie.
    update([0, 1, 0], {'Enabled': False, 'DurationSeconds': 120})
    disabled = call(blue_cookie); assert disabled.json()['backend'] == 'green'
    assert disabled.raw.headers.getlist('Set-Cookie') == ['a=one', 'b=two']
    # A rule cannot use a pin to a group it no longer forwards to.
    single = update([1], selected=[groups[1]])['Listeners'][0]
    assert 'TargetGroupArn' not in single['DefaultActions'][0]
    assert call(blue_cookie).json()['backend'] == 'green'
    # Removing listeners and groups cascades token storage, without leaving stale pins.
    api.delete_load_balancer(LoadBalancerArn=second['LoadBalancerArn'])
    api.delete_load_balancer(LoadBalancerArn=w['lb']['LoadBalancerArn'])
    with sqlite3.connect(w['database']) as db:
        assert db.execute('SELECT count(*) FROM elbv2_group_cookies').fetchone()[0] == 0


def test_stickiness_expiration_validation_and_storage_failure(weighted):
    import time
    w = weighted; api = w['api']; groups = w['groups']; lid = w['listener']['ListenerArn']
    def update(weights, duration=1):
        return api.modify_listener(ListenerArn=lid, DefaultActions=action(groups, weights, {'Enabled': True, 'DurationSeconds': duration}))
    def call(token=None):
        w['session'].cookies.clear()
        return w['session'].get(w['url'], headers={'Cookie': 'AWSALBTG=' + token} if token else {}, timeout=5)
    for config in [{'Enabled': True}, {'Enabled': True, 'DurationSeconds': 604801}]:
        error('ValidationError', api.modify_listener, ListenerArn=lid, DefaultActions=action(groups, [1, 0, 0], config))
    assert api.describe_listeners(ListenerArns=[lid])['Listeners'] == [w['listener']]
    update([1, 0, 0]); blue = call().cookies['AWSALBTG']; update([0, 1, 0])
    time.sleep(0.6)
    refreshed = call(blue); assert refreshed.json()['backend'] == 'blue' and refreshed.cookies['AWSALBTG'] == blue
    time.sleep(0.6)
    assert call(blue).json()['backend'] == 'blue'
    time.sleep(1.1)
    assert call(blue).json()['backend'] == 'green'
    # A duration reduction applies to an already issued cookie.
    update([1, 0, 0], 120); blue = call().cookies['AWSALBTG']
    time.sleep(1.1); update([0, 1, 0], 1)
    assert call(blue).json()['backend'] == 'green'
    # A valid pin keeps working when every configured weight is zero.
    update([1, 0, 0], 120); blue = call().cookies['AWSALBTG']; update([0, 0, 0], 120)
    assert call(blue).json()['backend'] == 'blue' and call().status_code == 503
    update([0, 1, 0], 120)
    with sqlite3.connect(w['database']) as db:
        db.execute("CREATE TRIGGER fail_cookie BEFORE INSERT ON elbv2_group_cookies BEGIN SELECT RAISE(ABORT,'cookie fault'); END")
    assert call().status_code == 500
    with sqlite3.connect(w['database']) as db: db.execute('DROP TRIGGER fail_cookie')
    assert call().json()['backend'] == 'green'
    with sqlite3.connect(w['database']) as db: db.execute('UPDATE elbv2_group_cookies SET expires=0')
    def count():
        with sqlite3.connect(w['database']) as db: return db.execute('SELECT count(*) FROM elbv2_group_cookies').fetchone()[0]
    wait_for(count, lambda value: value == 0)


def test_weighted_sticky_module_removal_preserves_cookies(weighted, emulator):
    import os
    binary = os.environ.get('AWS_MOCK_EC2_ONLY_BINARY')
    restored = os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if not binary or not restored: pytest.skip('Set EC2-only and ELBv2 binary paths')
    w = weighted; api = w['api']; groups = w['groups']; lid = w['listener']['ListenerArn']
    sticky = {'Enabled': True, 'DurationSeconds': 120}
    api.modify_listener(ListenerArn=lid, DefaultActions=action(groups, [1, 0, 0], sticky))
    response = w['session'].get(w['url'], timeout=5); assert response.json()['backend'] == 'blue'
    token = response.cookies['AWSALBTG']
    api.modify_listener(ListenerArn=lid, DefaultActions=action(groups, [0, 1, 0], sticky))
    w['process'].kill(); w['process'].wait(timeout=10)
    process, _, _ = emulator(executable=binary)
    error('NotImplemented', api.describe_load_balancers)
    error('DependencyViolation', w['ec2'].delete_subnet, SubnetId=w['subnets'][0])
    with sqlite3.connect(w['database']) as db:
        assert db.execute('SELECT target_group FROM elbv2_group_cookies WHERE token=?', (token,)).fetchone()[0] == groups[0]
    process.kill(); process.wait(timeout=10); emulator(executable=restored)
    assert w['session'].get(w['url'], timeout=5).json()['backend'] == 'blue'
    api.delete_listener(ListenerArn=lid)
    api.delete_target_group(TargetGroupArn=groups[0])
    with sqlite3.connect(w['database']) as db:
        assert db.execute('SELECT count(*) FROM elbv2_group_cookies WHERE token=?', (token,)).fetchone()[0] == 0


def test_weighted_http_and_native_lambda_groups(weighted, emulator):
    import os
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1': pytest.skip('Requires native Lambda runtime')
    from test_lambda_runtime import create, client as lambda_client
    w = weighted; api = w['api']; functions = lambda_client(w['endpoint'])
    function = create(functions, 'weighted-alb', '''def handler(event,context):
 return {'statusCode':200,'multiValueHeaders':{'Content-Type':['application/json'],'Set-Cookie':['one=1','two=2']},'body':'{"backend":"lambda"}'}
''')
    group = api.create_target_group(Name='weighted-lambda', TargetType='lambda')['TargetGroups'][0]['TargetGroupArn']
    api.modify_target_group_attributes(TargetGroupArn=group, Attributes=[{'Key': 'lambda.multi_value_headers.enabled', 'Value': 'true'}])
    api.register_targets(TargetGroupArn=group, Targets=[{'Id': function['FunctionArn']}])
    sticky = {'Enabled': True, 'DurationSeconds': 120}; groups = [w['groups'][0], group]; lid = w['listener']['ListenerArn']
    try:
        api.modify_listener(ListenerArn=lid, DefaultActions=action(groups, [0, 1], sticky))
        response = w['session'].get(w['url'], timeout=30)
        assert response.json()['backend'] == 'lambda'
        assert response.raw.headers.getlist('Set-Cookie')[:2] == ['one=1', 'two=2']
        api.modify_listener(ListenerArn=lid, DefaultActions=action(groups, [1, 0], sticky))
        assert w['session'].get(w['url'], timeout=30).json()['backend'] == 'lambda'
        w['process'].kill(); w['process'].wait(timeout=10); emulator()
        assert w['session'].get(w['url'], timeout=30).json()['backend'] == 'lambda'
        w['session'].cookies.clear()
        assert w['session'].get(w['url'], timeout=5).json()['backend'] == 'blue'
        with sqlite3.connect(w['database']) as db:
            assert db.execute('SELECT count(*) FROM elbv2_request_counts WHERE target_group=?', (group,)).fetchone()[0] == 0
    finally:
        api.delete_listener(ListenerArn=lid); api.delete_target_group(TargetGroupArn=group)
        functions.delete_function(FunctionName=function['FunctionName'])


def test_sticky_https_cors_cookie_and_multiple_cookie_headers(weighted):
    import http.client
    import json
    from test_elbv2_tls import certificate, material, acm_client, connect, POLICY
    w = weighted; api = w['api']; groups = w['groups']; sticky = {'Enabled': True, 'DurationSeconds': 120}
    root = certificate('weighted root', ca=True); pair = certificate(issuer=root)
    acm = acm_client(w['endpoint']); certificate_arn = acm.import_certificate(**material(pair, [root]))['CertificateArn']
    port = free_port()
    listener = api.create_listener(LoadBalancerArn=w['lb']['LoadBalancerArn'], Port=port, Protocol='HTTPS', Certificates=[{'CertificateArn': certificate_arn}], SslPolicy=POLICY, DefaultActions=action(groups, [1, 0, 0], sticky))['Listeners'][0]
    def request(extra=''):
        with connect(w['lb']['DNSName'], port, root) as stream:
            stream.sendall(f'GET / HTTP/1.1\r\nHost: app.local\r\nOrigin: https://example.test\r\n{extra}Connection: close\r\n\r\n'.encode())
            response = http.client.HTTPResponse(stream); response.begin()
            assert response.status == 200
            return response.headers.get_all('Set-Cookie'), json.loads(response.read())
    cookies, value = request(); assert value['backend'] == 'blue'
    assert cookies[:2] == ['a=one', 'b=two'] and cookies[-1].endswith('; SameSite=None; Secure')
    cors_cookie = cookies[-1].split(';')[0]
    api.modify_listener(ListenerArn=listener['ListenerArn'], DefaultActions=action(groups, [0, 1, 0], sticky))
    assert request()[1]['backend'] == 'green'
    assert request('Cookie: AWSALBTG=invalid\r\nCookie: ' + cors_cookie + '\r\n')[1]['backend'] == 'blue'
    api.delete_listener(ListenerArn=listener['ListenerArn']); acm.delete_certificate(CertificateArn=certificate_arn)

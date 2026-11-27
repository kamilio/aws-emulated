import datetime as dt
import email.utils
import sqlite3
import time

import pytest

from test_autoscaling import wait_for
from test_elbv2_weighted import weighted, action
from test_launch_templates import error


@pytest.fixture
def targets(weighted):
    w = weighted; api = w['api']; group = w['groups'][0]
    api.modify_listener(ListenerArn=w['listener']['ListenerArn'], DefaultActions=[{'Type': 'forward', 'TargetGroupArn': group}])
    green = api.describe_target_health(TargetGroupArn=w['groups'][1])['TargetHealthDescriptions'][0]['Target']
    api.register_targets(TargetGroupArn=group, Targets=[green])
    wait_for(lambda: api.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'], lambda rows: len(rows) == 2 and all(r['TargetHealth']['State'] == 'healthy' for r in rows))
    w['group'] = group
    yield w


def attrs(w, **values):
    return w['api'].modify_target_group_attributes(TargetGroupArn=w['group'], Attributes=[{'Key': k, 'Value': str(v).lower() if isinstance(v, bool) else str(v)} for k, v in values.items()])


def call(w, cookie=None, path='', **headers):
    w['session'].cookies.clear()
    if cookie: headers['Cookie'] = cookie
    return w['session'].get(w['url'] + path, headers=headers, timeout=5, allow_redirects=False)


def enable(w, mode='lb_cookie', duration=120, name='a'):
    return attrs(w, **{'stickiness.enabled': True, 'stickiness.type': mode, f'stickiness.{mode}.duration_seconds': duration, 'stickiness.app_cookie.cookie_name': name if mode == 'app_cookie' else ''})


def test_duration_cookie_health_draining_disabled_restart_and_cleanup(targets, emulator):
    w = targets; api = w['api']; enable(w)
    first = call(w); selected = first.json()['backend']; token = first.cookies['AWSALB']; cookie = 'AWSALB=' + token
    assert first.cookies['AWSALBCORS'] == token
    fields = first.raw.headers.getlist('Set-Cookie'); assert fields[:2] == ['a=one', 'b=two'] and len(fields) == 4
    assert 'Max-Age' not in fields[2] and fields[3].endswith('; SameSite=None; Secure')
    expiry = email.utils.parsedate_to_datetime(fields[2].split('Expires=')[1]); assert 604790 < (expiry - dt.datetime.now(dt.timezone.utc)).total_seconds() <= 604800
    for _ in range(5): assert call(w, cookie).json()['backend'] == selected
    second = call(w); assert second.json()['backend'] != selected
    assert call(w, cookie + '; AWSALBCORS=' + second.cookies['AWSALB']).json()['backend'] != selected
    assert call(w, 'AWSALB=invalid').status_code == 200
    w['process'].kill(); w['process'].wait(timeout=10); emulator()
    assert call(w, cookie).json()['backend'] == selected
    # Blue becomes unhealthy; its existing client must move and stay on green.
    blue = first if selected == 'blue' else second; blue_cookie = 'AWSALB=' + blue.cookies['AWSALB']
    w['blue']['healthy'] = False
    health = lambda: api.describe_target_health(TargetGroupArn=w['group'])['TargetHealthDescriptions']
    wait_for(health, lambda rows: any(r['TargetHealth']['State'] == 'unhealthy' for r in rows), timeout=25)
    moved = call(w, blue_cookie); assert moved.json()['backend'] == 'green'
    w['blue']['healthy'] = True
    wait_for(health, lambda rows: all(r['TargetHealth']['State'] == 'healthy' for r in rows), timeout=25)
    assert call(w, 'AWSALB=' + moved.cookies['AWSALB']).json()['backend'] == 'green'
    green = api.describe_target_health(TargetGroupArn=w['groups'][1])['TargetHealthDescriptions'][0]['Target']
    api.deregister_targets(TargetGroupArn=w['group'], Targets=[green])
    assert call(w, 'AWSALB=' + moved.cookies['AWSALB']).json()['backend'] == 'blue'
    attrs(w, **{'stickiness.enabled': False})
    response = call(w, cookie); assert response.raw.headers.getlist('Set-Cookie') == ['a=one', 'b=two']
    api.delete_listener(ListenerArn=w['listener']['ListenerArn']); api.delete_target_group(TargetGroupArn=w['group'])
    with sqlite3.connect(w['database']) as db: assert db.execute('SELECT count(*) FROM elbv2_target_cookies').fetchone()[0] == 0


@pytest.mark.parametrize('mode', ['lb_cookie', 'app_cookie'])
def test_cookie_expiry_refresh_scope_and_database_failure(targets, mode):
    w = targets; enable(w, mode=mode, duration=1)
    name = 'AWSALB' if mode == 'lb_cookie' else 'AWSALBAPP-0'
    prefix = name + '=' if mode == 'lb_cookie' else 'a=one; ' + name + '='
    first = call(w); cookie = prefix + first.cookies[name]; selected = first.json()['backend']
    time.sleep(.6); assert call(w, cookie).json()['backend'] == selected
    time.sleep(.6); assert call(w, cookie).json()['backend'] == selected
    time.sleep(1.1); expired = call(w, cookie); assert expired.json()['backend'] != selected
    assert expired.cookies[name] != first.cookies[name]
    for value in ['0', '604801']:
        error('NotImplemented', attrs, w=w, **{'stickiness.lb_cookie.duration_seconds': value})
    enable(w, mode=mode)
    first = call(w); token = first.cookies[name]
    forged = token[:-1] + ('0' if token[-1] != '0' else '1')
    assert call(w, prefix + forged).cookies[name] != forged
    assert call(w, prefix + '%' + token).cookies[name] != token
    with sqlite3.connect(w['database']) as db:
        db.execute("CREATE TRIGGER fail_target_cookie BEFORE INSERT ON elbv2_target_cookies BEGIN SELECT RAISE(ABORT,'cookie write failure'); END")
    assert call(w).status_code == 500
    with sqlite3.connect(w['database']) as db: db.execute('DROP TRIGGER fail_target_cookie')
    assert call(w).status_code == 200
    with sqlite3.connect(w['database']) as db: db.execute('UPDATE elbv2_target_cookies SET expires=0')
    def count():
        with sqlite3.connect(w['database']) as db: return db.execute('SELECT count(*) FROM elbv2_target_cookies').fetchone()[0]
    wait_for(count, lambda n: n == 0)


def test_application_cookies_require_backend_cookie_and_client_pair(targets, emulator):
    w = targets; enable(w, mode='app_cookie')
    # The redirect backend emits no application cookie, so a new pin cannot start.
    response = call(w, path='/redirect'); assert response.status_code == 302 and not response.cookies
    first = call(w); token = first.cookies['AWSALBAPP-0']; selected = first.json()['backend']; cookie = f'a=one; AWSALBAPP-0={token}'
    assert first.raw.headers.getlist('Set-Cookie')[:2] == ['a=one', 'b=two'] and 'AWSALB' not in first.cookies
    for _ in range(3): assert call(w, cookie).json()['backend'] == selected
    assert call(w, f'AWSALBAPP-0={token}').json()['backend'] != selected
    assert call(w, 'a=one').cookies['AWSALBAPP-0'] != token
    # Only the custom cookie name matters; its value passes through unchanged.
    response = call(w, f'a=changed; AWSALBAPP-0={token}')
    assert response.json()['backend'] != selected  # The missing-cookie request above selected a new target for this token.
    assert 'a=changed' in response.json()['headers']['cookie']
    selected = response.json()['backend']
    response = call(w, cookie, '/redirect'); assert response.status_code == 302 and response.cookies['AWSALBAPP-0'] == token
    response = call(w, cookie, Origin='https://example.test', **{'User-Agent': 'Chrome/123.0.0.0'})
    assert response.raw.headers.getlist('Set-Cookie')[-1].endswith('; SameSite=None; Secure')
    w['process'].kill(); w['process'].wait(timeout=10); emulator()
    assert call(w, cookie).json()['backend'] == selected
    enable(w, mode='app_cookie', name='missing')
    response = call(w, cookie); assert 'AWSALBAPP-0' not in response.cookies
    error('ValidationError', attrs, w=w, **{'stickiness.app_cookie.cookie_name': ''})
    for name in ['AWSALB', 'AWSALBAPP-custom', 'AWSALBTG', 'has space', 'bad;name']:
        error('NotImplemented', attrs, w=w, **{'stickiness.app_cookie.cookie_name': name})


def test_application_cookie_tracks_separate_rule_groups_and_weighted_validation(targets):
    w = targets; api = w['api']; enable(w, mode='app_cookie')
    group = w['groups'][1]
    api.modify_target_group_attributes(TargetGroupArn=group, Attributes=[{'Key': 'stickiness.enabled', 'Value': 'true'}, {'Key': 'stickiness.type', 'Value': 'app_cookie'}, {'Key': 'stickiness.app_cookie.cookie_name', 'Value': 'b'}])
    api.create_rule(ListenerArn=w['listener']['ListenerArn'], Priority=1, Conditions=[{'Field': 'path-pattern', 'Values': ['/green']}], Actions=[{'Type': 'forward', 'TargetGroupArn': group}])
    first = call(w); token = first.cookies['AWSALBAPP-0']; cookie = f'a=one; b=two; AWSALBAPP-0={token}'
    assert call(w, cookie, '/green').cookies['AWSALBAPP-0'] == token
    assert call(w, cookie).json()['backend'] == first.json()['backend']
    with sqlite3.connect(w['database']) as db:
        assert db.execute('SELECT count(*) FROM elbv2_target_cookies WHERE token=?', (token,)).fetchone()[0] == 2
    weighted = action(w['groups'][:2], [1, 1], {'Enabled': True, 'DurationSeconds': 120})
    error('ValidationError', api.modify_listener, ListenerArn=w['listener']['ListenerArn'], DefaultActions=weighted)
    attrs(w, **{'stickiness.type': 'lb_cookie'})
    api.modify_target_group_attributes(TargetGroupArn=group, Attributes=[{'Key': 'stickiness.enabled', 'Value': 'false'}])
    error('ValidationError', api.modify_listener, ListenerArn=w['listener']['ListenerArn'], DefaultActions=action(w['groups'][:2], [1, 1]))
    api.modify_listener(ListenerArn=w['listener']['ListenerArn'], DefaultActions=weighted)
    error('ValidationError', attrs, w=w, **{'stickiness.type': 'app_cookie'})
    api.modify_listener(ListenerArn=w['listener']['ListenerArn'], DefaultActions=action(w['groups'][:2], [1, 0], {'Enabled': True, 'DurationSeconds': 120}))
    both = call(w); assert 'AWSALBTG' in both.cookies and 'AWSALB' in both.cookies
    # Failed attribute writes preserve every attribute in the batch.
    before = api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes']
    error('NotImplemented', attrs, w=w, **{'stickiness.lb_cookie.duration_seconds': '30', 'load_balancing.cross_zone.enabled': False})
    assert api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes'] == before


def test_target_cookie_scope_https_and_multiple_headers(targets):
    import http.client
    import json
    from test_elbv2_tls import certificate, material, acm_client, connect, POLICY
    from test_elbv2 import free_port
    w = targets; api = w['api']; enable(w)
    first = call(w); token = first.cookies['AWSALB']; selected = first.json()['backend']
    root = certificate('target cookie root', ca=True); pair = certificate(issuer=root)
    acm = acm_client(w['endpoint']); certificate_arn = acm.import_certificate(**material(pair, [root]))['CertificateArn']
    port = free_port()
    listener = api.create_listener(LoadBalancerArn=w['lb']['LoadBalancerArn'], Port=port, Protocol='HTTPS', Certificates=[{'CertificateArn': certificate_arn}], SslPolicy=POLICY, DefaultActions=[{'Type': 'forward', 'TargetGroupArn': w['group']}])['Listeners'][0]
    with connect(w['lb']['DNSName'], port, root) as stream:
        stream.sendall(f'GET / HTTP/1.1\r\nHost: app.local\r\nCookie: AWSALB=invalid\r\nCookie: AWSALBCORS={token}\r\nConnection: close\r\n\r\n'.encode())
        response = http.client.HTTPResponse(stream); response.begin(); assert response.status == 200
        assert json.loads(response.read())['backend'] == selected
        assert response.headers.get_all('Set-Cookie')[-1].endswith('; SameSite=None; Secure')
    other = api.create_load_balancer(Name='target-scope-other', Subnets=w['subnets'])['LoadBalancers'][0]
    other_port = free_port()
    api.create_listener(LoadBalancerArn=other['LoadBalancerArn'], Port=other_port, Protocol='HTTP', DefaultActions=[{'Type': 'forward', 'TargetGroupArn': w['group']}])
    w['session'].cookies.clear()
    response = w['session'].get(f'http://{other["DNSName"]}:{other_port}', headers={'Cookie': 'AWSALB=' + token}, timeout=5)
    assert response.cookies['AWSALB'] != token
    other_token = response.cookies['AWSALB']
    api.delete_load_balancer(LoadBalancerArn=other['LoadBalancerArn'])
    with sqlite3.connect(w['database']) as db:
        assert db.execute('SELECT count(*) FROM elbv2_target_cookies WHERE token=?', (other_token,)).fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM elbv2_target_cookies WHERE token=?', (token,)).fetchone()[0] == 1
    api.delete_listener(ListenerArn=listener['ListenerArn']); acm.delete_certificate(CertificateArn=certificate_arn)


@pytest.mark.parametrize('mode', ['lb_cookie', 'app_cookie'])
def test_target_cookie_module_switch_and_attribute_rollback(targets, emulator, mode):
    import os
    ec2 = os.environ.get('AWS_MOCK_EC2_ONLY_BINARY'); elb = os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if not ec2 or not elb: pytest.skip('Set standalone EC2 and ELBv2 binaries')
    w = targets; api = w['api']; enable(w, mode=mode)
    first = call(w); name = 'AWSALB' if mode == 'lb_cookie' else 'AWSALBAPP-0'
    cookie = ('a=one; ' if mode == 'app_cookie' else '') + name + '=' + first.cookies[name]
    before = api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes']
    with sqlite3.connect(w['database']) as db:
        db.execute("CREATE TRIGGER fail_target_attrs BEFORE UPDATE ON elbv2_resources WHEN NEW.kind='targetgroup' BEGIN SELECT RAISE(ABORT,'attributes failed'); END")
    error('InternalError', attrs, w=w, **{'stickiness.enabled': False})
    assert api.describe_target_group_attributes(TargetGroupArn=w['group'])['Attributes'] == before
    with sqlite3.connect(w['database']) as db: db.execute('DROP TRIGGER fail_target_attrs')
    w['process'].kill(); w['process'].wait(timeout=10); process, _, _ = emulator(executable=ec2)
    error('NotImplemented', api.describe_load_balancers)
    with sqlite3.connect(w['database']) as db: assert db.execute('SELECT count(*) FROM elbv2_target_cookies').fetchone()[0] == 1
    process.kill(); process.wait(timeout=10); emulator(executable=elb)
    assert call(w, cookie).json()['backend'] == first.json()['backend']


@pytest.mark.parametrize('mode', ['lb_cookie', 'app_cookie'])
def test_group_deletion_during_response_preserves_in_flight_request(targets, mode):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    w = targets; api = w['api']; enable(w, mode=mode)
    first = call(w)
    if first.json()['backend'] != 'blue': first = call(w)
    name = 'AWSALB' if mode == 'lb_cookie' else 'AWSALBAPP-0'
    cookie = ('a=one; ' if mode == 'app_cookie' else '') + name + '=' + first.cookies[name]
    w['blue']['entered'] = threading.Event(); w['blue']['release'] = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(call, w, cookie, '/slow')
        try:
            assert w['blue']['entered'].wait(5)
            api.modify_listener(ListenerArn=w['listener']['ListenerArn'], DefaultActions=[{'Type': 'fixed-response', 'FixedResponseConfig': {'StatusCode': '200', 'MessageBody': 'changed'}}])
            api.delete_target_group(TargetGroupArn=w['group'])
        finally: w['blue']['release'].set()
        response = pending.result(timeout=5)
    assert response.status_code == 200 and response.json()['backend'] == 'blue'
    assert name not in response.cookies
    with sqlite3.connect(w['database']) as db: assert db.execute('SELECT count(*) FROM elbv2_target_cookies').fetchone()[0] == 0

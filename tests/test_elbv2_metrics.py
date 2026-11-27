import datetime as dt
import os
import sqlite3
import time
from contextlib import contextmanager

import pytest
import requests

from test_elbv2 import backend, client, free_port, network
from test_instances import ec2_client
from test_autoscaling import wait_for
from test_cloudwatch_metrics import client as cloudwatch


def binary():
    return os.environ.get('AWS_MOCK_ELBV2_CLOUDWATCH_BINARY')


@contextmanager
def infrastructure(emulator):
    process, endpoint, database = emulator(executable=binary())
    ec2, api = ec2_client(endpoint), client(endpoint)
    vpc, subnets = network(ec2)
    lb = api.create_load_balancer(Name='counted', Subnets=subnets)['LoadBalancers'][0]
    tg = api.create_target_group(Name='counted', Protocol='HTTP', Port=8080, VpcId=vpc, TargetType='ip', HealthCheckPath='/health', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    api.modify_target_group_attributes(TargetGroupArn=tg, Attributes=[{'Key': 'deregistration_delay.timeout_seconds', 'Value': '1'}])
    port = free_port()
    listener = api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol='HTTP', Port=port, DefaultActions=[{'Type': 'forward', 'TargetGroupArn': tg}])['Listeners'][0]['ListenerArn']
    session = requests.Session(); session.trust_env = False
    try:
        yield process, endpoint, database, api, lb, tg, listener, session, f'http://{lb["DNSName"]}:{port}'
    finally:
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
        api.delete_target_group(TargetGroupArn=tg)
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
        session.close()


def dimensions(lb, tg):
    return [{'Name': 'TargetGroup', 'Value': tg.rsplit(':', 1)[1]}, {'Name': 'LoadBalancer', 'Value': lb['LoadBalancerArn'].split(':loadbalancer/')[1]}]


def samples(cw, dims):
    return cw.get_metric_statistics(Namespace='AWS/ApplicationELB', MetricName='RequestCountPerTarget', Dimensions=dims, Unit='Count', StartTime=dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1), EndTime=dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=1), Period=60, Statistics=['Sum', 'SampleCount'])['Datapoints']


def total(cw, dims):
    return sum(point['Sum'] for point in samples(cw, dims))


def pending(database):
    # Idle zero buckets are checked separately.
    with sqlite3.connect(database) as db:
        return db.execute('SELECT slot,value FROM elbv2_request_counts WHERE value>0 ORDER BY slot').fetchall()


def close_minute(database):
    # Move real request counts to a closed minute, without inventing measurements.
    with sqlite3.connect(database) as db:
        db.execute('UPDATE elbv2_request_counts SET slot=slot-600 WHERE value>0 AND slot>=?', (int(time.time() // 60) * 60,))


def health(api, tg, states):
    return wait_for(lambda: api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'], lambda rows: sorted(r['TargetHealth']['State'] for r in rows) == sorted(states), timeout=25)


def test_routed_counts_healthy_fail_open_rules_scope_and_real_minute(emulator):
    with infrastructure(emulator) as (_, endpoint, database, api, lb, tg, listener, session, url), backend('one') as (one, first), backend('two') as (two, second):
        cw = cloudwatch(endpoint); dims = dimensions(lb, tg)
        targets = [{'Id': '127.0.0.1', 'Port': one}, {'Id': '127.0.0.1', 'Port': two}]
        # No chosen backend, fixed responses and redirects must not add counts.
        assert session.get(url, timeout=5).status_code == 503
        api.create_rule(ListenerArn=listener, Priority=1, Conditions=[{'Field': 'path-pattern', 'Values': ['/fixed']}], Actions=[{'Type': 'fixed-response', 'FixedResponseConfig': {'StatusCode': '200'}}])
        api.create_rule(ListenerArn=listener, Priority=2, Conditions=[{'Field': 'path-pattern', 'Values': ['/redirect']}], Actions=[{'Type': 'redirect', 'RedirectConfig': {'StatusCode': 'HTTP_302', 'Path': '/fixed'}}])
        assert session.get(url + '/fixed', timeout=5).status_code == 200
        assert session.get(url + '/redirect', allow_redirects=False, timeout=5).status_code == 302
        assert not pending(database) and total(cw, dims) == 0
        api.register_targets(TargetGroupArn=tg, Targets=targets)
        health(api, tg, ['healthy', 'healthy'])
        assert not pending(database)  # Actual health checks are excluded.
        for _ in range(4): assert session.get(url, timeout=5).status_code == 200
        # Exercise a real minute boundary, not just the accelerated boundary below.
        wait_for(lambda: total(cw, dims), lambda value: value == 2, timeout=65)
        assert total(cw, dims[:1]) == 2
        assert not pending(database)
        assert not samples(cloudwatch(endpoint, region='eu-west-1'), dims)
        assert not samples(cloudwatch(endpoint, account='111122223333'), dims)
        assert not samples(cw, dims[1:])
        first['healthy'] = False
        health(api, tg, ['healthy', 'unhealthy'])
        for _ in range(3): assert session.get(url, timeout=5).json()['backend'] == 'two'
        second['healthy'] = False
        health(api, tg, ['unhealthy', 'unhealthy'])
        for _ in range(4): assert session.get(url, timeout=5).status_code == 200
        close_minute(database)
        wait_for(lambda: total(cw, dims), lambda value: value == 7)
        assert total(cw, dims[:1]) == 7
        # A failed connection is still a routed request, with one remaining target.
        api.deregister_targets(TargetGroupArn=tg, Targets=targets)
        dead = free_port()
        api.register_targets(TargetGroupArn=tg, Targets=[{'Id': '127.0.0.1', 'Port': dead}])
        assert session.get(url, timeout=5).status_code == 502
        close_minute(database)
        wait_for(lambda: total(cw, dims), lambda value: value == 8)
        previous = samples(cw, dims)
        time.sleep(2)
        assert total(cw, dims) == sum(row['Sum'] for row in previous) and not pending(database)
        # Deleting a target group clears unpublished counts but keeps published metrics.
        assert session.get(url, timeout=5).status_code == 502
        api.delete_listener(ListenerArn=listener)
        api.delete_target_group(TargetGroupArn=tg)
        assert not pending(database) and total(cw, dims) == 8


def test_publication_rollback_crash_replay_and_record_failure_preserve_traffic(emulator):
    with infrastructure(emulator) as (process, endpoint, database, api, lb, tg, _, session, url), backend('live') as (port, _):
        cw = cloudwatch(endpoint); dims = dimensions(lb, tg)
        api.register_targets(TargetGroupArn=tg, Targets=[{'Id': '127.0.0.1', 'Port': port}])
        health(api, tg, ['healthy'])
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_metric_ack BEFORE DELETE ON elbv2_request_counts BEGIN SELECT RAISE(FAIL,'metric acknowledgement failed'); END")
        for _ in range(3): assert session.get(url, timeout=5).status_code == 200
        close_minute(database)
        wait_for(lambda: database.with_name('server.log').read_text(), lambda log: 'metric acknowledgement failed' in log)
        assert total(cw, dims) == 0 and sum(v for _, v in pending(database)) == 3
        process.kill(); process.wait(timeout=10)
        process, _, _ = emulator(executable=binary())
        wait_for(lambda: database.with_name('server.log').read_text(), lambda log: 'metric acknowledgement failed' in log)
        assert total(cw, dims) == 0 and sum(v for _, v in pending(database)) == 3
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_metric_ack')
        wait_for(lambda: total(cw, dims), lambda value: value == 3)
        assert total(cw, dims[:1]) == 3 and not pending(database)
        process.kill(); process.wait(timeout=10); emulator(executable=binary())
        time.sleep(2)
        assert total(cw, dims) == 3
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_metric_record BEFORE INSERT ON elbv2_request_counts BEGIN SELECT RAISE(FAIL,'metric record failed'); END")
        assert session.get(url, timeout=5).status_code == 200
        assert not pending(database)
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_metric_record')
        assert session.get(url, timeout=5).status_code == 200
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
        assert not pending(database) and total(cw, dims) == 3


def test_pending_counts_survive_cloudwatch_module_removal_and_deletion(emulator):
    reduced = os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if not reduced: pytest.skip('Set AWS_MOCK_ELBV2_ONLY_BINARY to an ELB build without CloudWatch')
    with infrastructure(emulator) as (process, endpoint, database, api, lb, tg, _, session, url), backend('live') as (port, _):
        api.register_targets(TargetGroupArn=tg, Targets=[{'Id': '127.0.0.1', 'Port': port}])
        health(api, tg, ['healthy'])
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER hold_counts BEFORE DELETE ON elbv2_request_counts BEGIN SELECT RAISE(FAIL,'hold counts'); END")
        assert session.get(url, timeout=5).status_code == 200
        process.kill(); process.wait(timeout=10)
        process, _, _ = emulator(executable=reduced)
        close_minute(database)
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER hold_counts')
        assert session.get(url, timeout=5).status_code == 200
        time.sleep(2)
        assert sum(v for _, v in pending(database)) == 1  # No invented samples while CW was absent.
        process.kill(); process.wait(timeout=10)
        process, _, _ = emulator(executable=binary())
        cw = cloudwatch(endpoint); dims = dimensions(lb, tg)
        wait_for(lambda: total(cw, dims), lambda value: value == 1)
        assert not pending(database)
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER hold_counts BEFORE DELETE ON elbv2_request_counts BEGIN SELECT RAISE(FAIL,'hold counts'); END")
        assert session.get(url, timeout=5).status_code == 200
        process.kill(); process.wait(timeout=10); emulator(executable=reduced)
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER hold_counts')
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
        assert not pending(database)  # FK cleanup also works without CloudWatch compiled in.


def test_concurrent_requests_and_expired_pending_counts(emulator):
    from concurrent.futures import ThreadPoolExecutor
    with infrastructure(emulator) as (_, endpoint, database, api, lb, tg, _, session, url), backend('one') as (one, _), backend('two') as (two, _), backend('three') as (three, _):
        cw = cloudwatch(endpoint); dims = dimensions(lb, tg)
        api.register_targets(TargetGroupArn=tg, Targets=[{'Id': '127.0.0.1', 'Port': port} for port in [one, two, three]])
        health(api, tg, ['healthy'] * 3)
        with ThreadPoolExecutor(max_workers=12) as pool:
            responses = list(pool.map(lambda _: session.get(url, timeout=10), range(36)))
        assert all(response.status_code == 200 for response in responses)
        assert {response.json()['backend'] for response in responses} == {'one', 'two', 'three'}
        close_minute(database)
        wait_for(lambda: total(cw, dims), lambda value: value == pytest.approx(12))
        assert total(cw, dims[:1]) == pytest.approx(12)
        # Counts too old for CloudWatch must not block publication of recent traffic.
        assert session.get(url, timeout=5).status_code == 200
        with sqlite3.connect(database) as db:
            db.execute('UPDATE elbv2_request_counts SET slot=?', (int(time.time() // 60) * 60 - 15 * 86400,))
        assert session.get(url, timeout=5).status_code == 200
        close_minute(database)
        wait_for(lambda: total(cw, dims), lambda value: value == pytest.approx(12 + 1 / 3))
        assert not pending(database)


def test_idle_zeroes_restart_detachment_and_no_downtime_backfill(emulator):
    with infrastructure(emulator) as (process, endpoint, database, api, lb, tg, listener, _, _):
        cw = cloudwatch(endpoint); dims = dimensions(lb, tg)
        # Even an empty attached target group has a genuine zero request count.
        first = wait_for(lambda: samples(cw, dims), bool, timeout=65)
        assert all(row['Sum'] == 0 and row['SampleCount'] == 1 for row in first)
        assert not pending(database)
        process.kill(); process.wait(timeout=10)
        # Simulate collector downtime by moving its one staged bucket back ten minutes.
        with sqlite3.connect(database) as db:
            db.execute('UPDATE elbv2_request_counts SET slot=slot-600')
        process, _, _ = emulator(executable=binary())
        wait_for(lambda: samples(cw, dims), lambda rows: len(rows) > len(first))
        actual = samples(cw, dims)
        assert all(row['Sum'] == 0 and row['SampleCount'] == 1 for row in actual)
        assert len(actual) <= len(first) + 2  # No invented samples for the intervening gap.
        # A listener that no longer forwards must stop staging idle request metrics.
        api.modify_listener(ListenerArn=listener, DefaultActions=[{'Type': 'fixed-response', 'FixedResponseConfig': {'StatusCode': '200'}}])
        with sqlite3.connect(database) as db:
            db.execute('UPDATE elbv2_request_counts SET slot=slot-600')
        def row_count():
            with sqlite3.connect(database) as db: return db.execute('SELECT COUNT(*) FROM elbv2_request_counts').fetchone()[0]
        wait_for(row_count, lambda count: count == 0)
        time.sleep(2)
        assert row_count() == 0

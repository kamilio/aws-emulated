"""Independent native warm pools use real EC2 configuration and loopback guest actions."""
import copy
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

from test_autoscaling import wait_for
from test_autoscaling_discovered_ec2 import create, group, independent, members
from test_discovered_logs import services
from test_service_discovery import publish


@pytest.fixture
def guests(independent, services):
    s = independent
    destination = s.ee
    instances, tokens, calls = {}, {}, []
    lock = threading.Lock()
    s.hold_reply = None
    s.accepted = threading.Event()
    s.release = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            data = self.rfile.read(int(self.headers['content-length']))
            payload = json.loads(data)
            action = self.headers.get('x-amz-target', '').rsplit('.', 1)[-1]
            if action == 'DescribeAutoScalingResources':
                # Templates and subnets are validated by the independent EC2 service.
                response = requests.post(destination, data=data, headers={
                    k: v for k, v in self.headers.items()
                    if k.lower() not in ['host', 'content-length']
                }, timeout=10)
                result = response.json()
                with lock:
                    result['instances'].update({
                        iid: copy.deepcopy(instances[iid])
                        for iid in payload['instances'] if iid in instances
                    })
                status = response.status_code
            else:
                assert action == 'ExecuteAutoScalingInstance', action
                task = payload['task']
                with lock:
                    calls.append(copy.deepcopy(task))
                    iid = task.get('instance')
                    if task['kind'] == 'launch' and not iid:
                        token = task['request']['ClientToken']
                        if token not in tokens:
                            iid = f'i-{len(tokens) + 1:017x}'
                            tokens[token] = iid
                            instances[iid] = {
                                'instanceId': iid,
                                'instanceType': task['request']['InstanceType'],
                                'instanceState': {'name': 'running', 'code': 16},
                                'placement': {'availabilityZone': 'us-east-1a'},
                                'subnetId': task['subnet'],
                            }
                        iid = tokens[token]
                    elif task['kind'] in ['start', 'stop', 'terminate']:
                        assert task['request']['InstanceId.1'] == iid
                        state, code = {
                            'start': ('running', 16),
                            'stop': ('stopped', 80),
                            'terminate': ('terminated', 48),
                        }[task['kind']]
                        instances[iid]['instanceState'] = {'name': state, 'code': code}
                    result = {'instancesSet': [copy.deepcopy(instances[iid])]}
                if s.hold_reply == task['kind']:
                    s.accepted.set()
                    s.release.wait(timeout=15)
                    return
                status = 200
            body = json.dumps(result).encode()
            self.send_response(status)
            self.send_header('content-type', 'application/json')
            self.send_header('content-length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    publish(s.root, dict(services.endpoints, ec2=f'http://127.0.0.1:{server.server_port}'))
    try:
        yield s, instances, calls
    finally:
        publish(s.root, services.endpoints)
        s.release.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def pool(api, count, state):
    return wait_for(
        lambda: api.describe_warm_pool(AutoScalingGroupName='workers')['Instances'],
        lambda rows: len(rows) == count and all(row['LifecycleState'] == f'Warmed:{state}' for row in rows),
    )


def delete(api, instances):
    api.delete_auto_scaling_group(AutoScalingGroupName='workers', ForceDelete=True)
    wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows)
    assert instances and all(i['instanceState']['name'] == 'terminated' for i in instances.values())


@pytest.mark.parametrize('state', ['Running', 'Stopped'])
def test_warm_capacity_promotes_existing_guests_and_reuses_scale_in(guests, state):
    s, instances, calls = guests
    api, *_ = create(s, desired=1)
    original = members(api, 1)[0]['InstanceId']
    api.put_warm_pool(AutoScalingGroupName='workers', PoolState=state,
                      InstanceReusePolicy={'ReuseOnScaleIn': True})
    warm = {row['InstanceId'] for row in pool(api, 2, state)}
    assert len(instances) == 3
    assert original not in warm
    assert all(instances[iid]['instanceState']['name'] == state.lower() for iid in warm)
    assert group(api)['DesiredCapacity'] == 1
    assert {row['InstanceId'] for row in group(api)['Instances']} == {original}

    api.set_desired_capacity(AutoScalingGroupName='workers', DesiredCapacity=3)
    active = {row['InstanceId'] for row in members(api, 3)}
    pool(api, 0, state)
    assert active == warm | {original}
    assert len(instances) == 3
    assert all(instances[iid]['instanceState']['name'] == 'running' for iid in active)
    if state == 'Stopped':
        assert warm <= {task['instance'] for task in calls if task['kind'] == 'start'}

    api.set_desired_capacity(AutoScalingGroupName='workers', DesiredCapacity=1)
    remaining = {row['InstanceId'] for row in members(api, 1)}
    reused = {row['InstanceId'] for row in pool(api, 2, state)}
    assert remaining | reused == active
    assert not remaining & reused
    assert len(instances) == 3
    assert all(instances[iid]['instanceState']['name'] == state.lower() for iid in reused)
    delete(api, instances)


def test_warm_minimum_resize_and_pool_deletion_preserve_active_capacity(guests):
    s, instances, _ = guests
    api, *_ = create(s, desired=1)
    active = members(api, 1)[0]['InstanceId']
    api.put_warm_pool(AutoScalingGroupName='workers', PoolState='Running',
                      MinSize=2, MaxGroupPreparedCapacity=2)
    pool(api, 2, 'Running')
    assert len(instances) == 3
    api.put_warm_pool(AutoScalingGroupName='workers', PoolState='Running',
                      MinSize=0, MaxGroupPreparedCapacity=2)
    pool(api, 1, 'Running')
    wait_for(lambda: [i for i in instances.values() if i['instanceState']['name'] != 'terminated'],
             lambda rows: len(rows) == 2)
    api.delete_warm_pool(AutoScalingGroupName='workers', ForceDelete=True)
    pool(api, 0, 'Running')
    wait_for(lambda: [i['instanceId'] for i in instances.values() if i['instanceState']['name'] != 'terminated'],
             lambda rows: rows == [active])
    assert members(api, 1)[0]['InstanceId'] == active
    assert group(api)['DesiredCapacity'] == 1
    delete(api, instances)


def test_pool_state_update_pagination_restart_and_default_termination(guests, emulator):
    from test_launch_templates import error

    s, instances, _ = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=2)
    ids = {row['InstanceId'] for row in pool(api, 2, 'Stopped')}
    assert group(api)['WarmPoolSize'] == 2
    assert group(api)['Instances'] == []
    page = api.describe_warm_pool(**args, MaxRecords=1)
    assert page['WarmPoolConfiguration'] == {
        'MinSize': 0, 'PoolState': 'Stopped', 'MaxGroupPreparedCapacity': 2,
        'InstanceReusePolicy': {'ReuseOnScaleIn': False}}
    error('InvalidNextToken', api.describe_warm_pool, **args, NextToken='invalid')
    error('ResourceInUse', api.delete_warm_pool, **args)
    error('ResourceInUse', api.delete_auto_scaling_group, **args)
    s.process.kill()
    s.process.wait(timeout=10)
    emulator(*s.args, executable=s.binary)
    last = api.describe_warm_pool(**args, NextToken=page['NextToken'])
    assert 'NextToken' not in last
    assert {row['InstanceId'] for row in page['Instances'] + last['Instances']} == ids
    api.put_warm_pool(**args, PoolState='Running', MaxGroupPreparedCapacity=-1)
    running = {row['InstanceId'] for row in pool(api, 3, 'Running')}
    assert running > ids
    api.set_desired_capacity(**args, DesiredCapacity=1)
    promoted = members(api, 1)[0]['InstanceId']
    assert promoted in running
    api.set_desired_capacity(**args, DesiredCapacity=0)
    replacement = {row['InstanceId'] for row in pool(api, 3, 'Running')}
    assert promoted not in replacement
    assert instances[promoted]['instanceState']['name'] == 'terminated'
    delete(api, instances)


@pytest.mark.parametrize('operation', ['launch', 'stop', 'start'])
def test_restart_replays_unacknowledged_guest_operation_once(guests, emulator, operation):
    s, instances, calls = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    s.hold_reply = operation
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=1)
    if operation == 'start':
        pool(api, 1, 'Stopped')
        api.set_desired_capacity(**args, DesiredCapacity=1)
    assert s.accepted.wait(timeout=15)
    s.process.kill()
    s.process.wait(timeout=10)
    s.hold_reply = None
    s.release.set()
    emulator(*s.args, executable=s.binary)
    rows = members(api, 1) if operation == 'start' else pool(api, 1, 'Stopped')
    assert [row['InstanceId'] for row in rows] == list(instances)
    attempts = [task for task in calls if task['kind'] == operation]
    assert len(attempts) == 2
    assert attempts[0]['id'] == attempts[1]['id']
    assert attempts[0]['request'] == attempts[1]['request']
    delete(api, instances)

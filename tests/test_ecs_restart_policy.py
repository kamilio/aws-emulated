import json
import os
import time
from datetime import datetime, timezone

import pytest
import requests
from test_ecs import client, start, definition
from test_ecs_runtime import runtime, docker, wait, empty
from test_ecs_logs import events, until
from test_logs import client as logs_client

PROGRAM = """import pathlib,signal,sys
p=pathlib.Path('/run-count');count=int(p.read_text())+1 if p.exists() else 1
p.write_text(str(count));print('boot-'+str(count),flush=True)
signal.signal(signal.SIGUSR1,lambda *_:sys.exit(42))
signal.signal(signal.SIGUSR2,lambda *_:sys.exit(0))
while True:signal.pause()
"""


def container(name='web', **kwargs):
    return dict({'name': name, 'image': 'public.ecr.aws/lambda/python:3.11', 'entryPoint': ['python3', '-u', '-c'],
                 'command': [PROGRAM], 'memory': 64, 'stopTimeout': 2,
                 'restartPolicy': {'enabled': True, 'restartAttemptPeriod': 60, 'ignoredExitCodes': [0]}}, **kwargs)


@pytest.mark.parametrize('policy', [
    {}, {'enabled': 'yes'}, {'enabled': True, 'restartAttemptPeriod': 59},
    {'enabled': True, 'restartAttemptPeriod': 1801}, {'enabled': True, 'restartAttemptPeriod': 60.5},
    {'enabled': True, 'ignoredExitCodes': list(range(51))}, {'enabled': True, 'ignoredExitCodes': ['42']},
])
def test_invalid_restart_policies_do_not_register_a_revision(emulator, policy):
    _, endpoint, _ = start(emulator); api = client(endpoint)
    response = requests.post(endpoint, headers={'x-amz-target': 'AmazonEC2ContainerServiceV20141113.RegisterTaskDefinition'}, json={'family': 'app', 'containerDefinitions': [container(restartPolicy=policy)]}, timeout=5)
    assert response.status_code == 400 and response.json()['__type'] == 'InvalidParameterException'
    assert not api.list_task_definitions()['taskDefinitionArns']


def native(task):
    return {v['name']: v['runtimeId'] for v in task['containers']}


def inspect(iid):
    return json.loads(docker('inspect', iid))[0]


def runtime_elapsed(iid, seconds):
    started = datetime.fromisoformat(inspect(iid)['State']['StartedAt'].replace('Z', '+00:00'))
    deadline = time.monotonic() + seconds + 10
    while (datetime.now(timezone.utc) - started).total_seconds() < seconds:
        assert time.monotonic() < deadline
        time.sleep(.5)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires a reachable Docker daemon')
def test_restart_preserves_container_disk_logs_task_and_crash_recovery(runtime, emulator):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); logs.create_log_group(logGroupName='/restart')
    log = {'logDriver': 'awslogs', 'options': {'awslogs-group': '/restart', 'awslogs-region': 'us-east-1', 'awslogs-stream-prefix': 'restart'}}
    task_definition = definition(api, containerDefinitions=[container(logConfiguration=log)])
    arn = api.run_task(cluster='app', taskDefinition=task_definition['taskDefinitionArn'])['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING'); iid = native(task)['web']
    until(lambda: any(v['message'] == 'boot-1' for v in events(logs, '/restart')))
    runtime_elapsed(iid, 61)
    original = inspect(iid)['State']['StartedAt']
    process.kill(); process.wait(timeout=15)
    docker('kill', '--signal=USR1', iid)
    until(lambda: inspect(iid)['State']['Status'] == 'exited')
    start(emulator)
    until(lambda: inspect(iid)['State']['Running'] and inspect(iid)['State']['StartedAt'] != original)
    until(lambda: any(v['message'] == 'boot-2' for v in events(logs, '/restart')))
    assert docker('exec', iid, 'cat', '/run-count').strip() == '2'
    restarted = wait(api, arn, 'RUNNING')
    assert native(restarted)['web'] == iid and restarted['startedAt'] == task['startedAt']
    assert [v['message'] for v in events(logs, '/restart')] == ['boot-1', 'boot-2']
    # A short second run is not restartable even if observation happens later.
    emulator.stop()
    docker('kill', '--signal=USR1', iid)
    until(lambda: inspect(iid)['State']['Status'] == 'exited')
    runtime_elapsed(iid, 61)
    start(emulator)
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['containers'][0]['exitCode'] == 42
    assert stopped['stopCode'] == 'EssentialContainerExited'
    assert [v['message'] for v in events(logs, '/restart')] == ['boot-1', 'boot-2']
    empty(owner)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires a reachable Docker daemon')
def test_nonessential_restarts_ignored_exits_and_user_stop(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    task_definition = definition(api, containerDefinitions=[container(), container('sidecar', essential=False)])
    arn = api.run_task(cluster='app', taskDefinition=task_definition['taskDefinitionArn'])['tasks'][0]['taskArn']
    ids = native(wait(api, arn, 'RUNNING'))
    runtime_elapsed(ids['sidecar'], 61)
    original = inspect(ids['sidecar'])['State']['StartedAt']
    docker('kill', '--signal=USR1', ids['sidecar'])
    until(lambda: inspect(ids['sidecar'])['State']['Running'] and inspect(ids['sidecar'])['State']['StartedAt'] != original)
    assert native(wait(api, arn, 'RUNNING')) == ids
    # Ignore successful exits even after the minimum running period.
    docker('kill', '--signal=USR2', ids['web'])
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'EssentialContainerExited'
    assert next(v for v in stopped['containers'] if v['name'] == 'web')['exitCode'] == 0
    # StopTask never restarts eligible containers.
    arn = api.run_task(cluster='app', taskDefinition=task_definition['taskDefinitionArn'])['tasks'][0]['taskArn']
    ids = native(wait(api, arn, 'RUNNING'))
    runtime_elapsed(ids['web'], 61)
    api.stop_task(cluster='app', task=arn)
    assert wait(api, arn, 'STOPPED')['stopCode'] == 'UserInitiated'
    empty(owner)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires a reachable Docker daemon')
@pytest.mark.parametrize('policy', [{'enabled': True}, {'enabled': False, 'restartAttemptPeriod': 60}])
def test_early_exit_does_not_restart_with_default_or_disabled_policy(runtime, policy):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    task_definition = definition(api, containerDefinitions=[container(restartPolicy=policy, command=['raise SystemExit(42)'])])
    arn = api.run_task(cluster='app', taskDefinition=task_definition['taskDefinitionArn'])['tasks'][0]['taskArn']
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'EssentialContainerExited'
    assert stopped['containers'][0]['exitCode'] == 42
    empty(owner)

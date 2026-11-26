import json
import os
import sqlite3
import time
from datetime import datetime

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, definition, start
from test_ecs_runtime import IMAGE, docker, empty, runtime, wait
from test_ecs_health import CHECK, native
from test_ecs_logs import events, failure, until
from test_logs import client as logs_client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')


def container(name, code='import time;time.sleep(600)', **kwargs):
    return dict({'name': name, 'image': IMAGE, 'entryPoint': ['python3', '-u', '-c'], 'command': [code], 'memory': 64, 'stopTimeout': 2}, **kwargs)


def dependency(name, condition):
    return [{'containerName': name, 'condition': condition}]


def pair(api, condition='HEALTHY', **kwargs):
    source = container('init', essential=False, healthCheck={'command': CHECK, 'interval': 5, 'timeout': 2, 'retries': 1, 'startPeriod': 120}, **kwargs)
    definition(api, containerDefinitions=[container('app', dependsOn=dependency('init', condition)), source])
    return api.run_task(cluster='app', taskDefinition='app', clientToken='dependency')['tasks'][0]['taskArn']


def waiting(api, arn):
    def check():
        task = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        return task if task['lastStatus'] == 'PENDING' and task['containers'][1]['lastStatus'] == 'RUNNING' else None
    task = until(check)
    assert task['containers'][0]['lastStatus'] == 'PENDING'
    assert 'runtimeId' not in task['containers'][0] and 'startedAt' not in task
    return task


def stop(api, arn, owner):
    api.stop_task(cluster='app', task=arn); result = wait(api, arn, 'STOPPED'); empty(owner)
    return result


@pytest.mark.parametrize('condition,exit_code', [('SUCCESS', 0), ('COMPLETE', 7), ('START', 7)])
def test_init_containers_run_before_dependents_regardless_of_definition_order(runtime, condition, exit_code):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, containerDefinitions=[
        container('app', dependsOn=dependency('init', condition)),
        container('init', 'raise SystemExit(' + str(exit_code) + ')', essential=False),
    ])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING')
    source = json.loads(docker('inspect', native(task, 'init')))[0]
    target = json.loads(docker('inspect', native(task)))[0]
    assert source['State']['ExitCode'] == exit_code
    assert source['State']['StartedAt'] < target['State']['StartedAt']
    if condition != 'START': assert source['State']['FinishedAt'] <= target['State']['StartedAt']
    assert abs(task['startedAt'].timestamp() - datetime.fromisoformat(target['State']['StartedAt'].replace('Z', '+00:00')).timestamp()) < .001
    stopped = stop(api, arn, owner)
    assert stopped['containers'][1]['exitCode'] == exit_code


def test_health_dependency_survives_restart_and_is_only_checked_during_startup(runtime, emulator):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn = pair(api); task = waiting(api, arn); initial = native(task, 'init')
    assert api.run_task(cluster='app', taskDefinition='app', clientToken='dependency')['tasks'][0]['taskArn'] == arn
    assert len(docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()) == 1
    process.kill(); process.wait(timeout=15)
    docker('exec', initial, 'touch', '/healthy')
    until(lambda: json.loads(docker('inspect', initial))[0]['State']['Health']['Status'] == 'healthy')
    start(emulator)
    task = wait(api, arn, 'RUNNING')
    assert native(task, 'init') == initial
    app_id = native(task)
    docker('exec', initial, 'rm', '/healthy')
    until(lambda: api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['containers'][1]['healthStatus'] == 'UNHEALTHY')
    task = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
    assert task['lastStatus'] == 'RUNNING' and native(task) == app_id
    stop(api, arn, owner)


def test_failed_success_dependency_never_starts_dependent(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, containerDefinitions=[container('app', dependsOn=dependency('init', 'SUCCESS')), container('init', 'raise SystemExit(17)', essential=False)])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'TaskFailedToStart' and 'requires init to exit successfully' in stopped['stoppedReason']
    assert 'runtimeId' not in stopped['containers'][0]
    assert stopped['containers'][1]['exitCode'] == 17
    empty(owner)


@pytest.mark.parametrize('condition', ['HEALTHY', 'COMPLETE', 'SUCCESS'])
def test_dependency_source_timeout_survives_emulator_restart(runtime, emulator, condition):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn = pair(api, condition, startTimeout=8); task = waiting(api, arn)
    state = json.loads(docker('inspect', native(task, 'init')))[0]['State']
    started = datetime.fromisoformat(state['StartedAt'].replace('Z', '+00:00')).timestamp()
    process.kill(); process.wait(timeout=15)
    until(lambda: time.time() >= started + 9)
    start(emulator)
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'TaskFailedToStart' and f'timed out waiting for init ({condition})' in stopped['stoppedReason']
    assert native(stopped, 'init') == native(task, 'init') and 'runtimeId' not in stopped['containers'][0]
    empty(owner)


def test_cancellation_while_dependency_is_pending_never_starts_dependent(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn = pair(api); waiting(api, arn)
    stopped = stop(api, arn, owner)
    assert stopped['stopCode'] == 'UserInitiated' and 'runtimeId' not in stopped['containers'][0]


def test_partial_start_write_failure_recovers_native_source_without_duplicate_work(runtime, emulator):
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_dependency BEFORE UPDATE OF document ON ecs_tasks WHEN json_extract(NEW.document,'$.lastStatus')='PENDING' AND json_extract(NEW.document,'$.containers[1].lastStatus')='RUNNING' BEGIN SELECT RAISE(FAIL,'injected dependency write failure'); END")
    arn = pair(api); failure(database, 'injected dependency write failure')
    ids = docker('ps', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
    assert len(ids) == 1
    original = json.loads(docker('inspect', ids[0]))[0]['Id']
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_dependency')
    docker('exec', original, 'touch', '/healthy')
    start(emulator)
    task = wait(api, arn, 'RUNNING')
    assert native(task, 'init') == original
    assert len(docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()) == 2
    stop(api, arn, owner)


def test_shutdown_reverses_dependency_order_and_flushes_final_logs(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); group = '/ecs/dependencies'; logs.create_log_group(logGroupName=group)
    def logged(name, parent=None):
        code = f'''import signal,time,sys
name={name!r}
def stop(*args):
 print('stop '+name+' '+str(time.time_ns()),flush=True);sys.exit(0)
signal.signal(signal.SIGTERM,stop)
print('start '+name+' '+str(time.time_ns()),flush=True)
while True:time.sleep(.1)
'''
        value = container(name, code, logConfiguration={'logDriver': 'awslogs', 'options': {'awslogs-group': group, 'awslogs-region': 'us-east-1', 'awslogs-stream-prefix': 'order'}})
        if parent: value['dependsOn'] = dependency(parent, 'START')
        return value
    definition(api, containerDefinitions=[logged('root'), logged('app', 'middle'), logged('middle', 'root')])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']; wait(api, arn, 'RUNNING')
    until(lambda: len(events(logs, group)) == 3)
    stop(api, arn, owner)
    recorded = {(parts[0], parts[1]): int(parts[2]) for v in events(logs, group) if len(parts := v['message'].split()) == 3}
    assert recorded['start', 'root'] < recorded['start', 'middle'] < recorded['start', 'app']
    assert recorded['stop', 'app'] < recorded['stop', 'middle'] < recorded['stop', 'root']


def test_invalid_timeout_and_dependency_graph_preserve_definition_revision(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint)
    for value in [-1, 2147483648]:
        with pytest.raises(ClientError): definition(api, containerDefinitions=[container('app', startTimeout=value)])
    for condition in ['START', 'COMPLETE', 'SUCCESS', 'HEALTHY']:
        with pytest.raises(ClientError): definition(api, containerDefinitions=[container('app', dependsOn=dependency('missing', condition))])
    for value in [0, 1, 121]:
        with pytest.raises(ClientError): definition(api, networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[container('app', startTimeout=value)])
    assert definition(api, containerDefinitions=[container('app', startTimeout=0)])['revision'] == 1
    empty(owner)


def test_removed_container_during_partial_start_is_not_recreated(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn = pair(api); task = waiting(api, arn)
    docker('rm', '-fv', native(task, 'init'))
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'EssentialContainerExited' and stopped['stoppedReason'] == 'A local task container was removed'
    assert native(stopped, 'init') == native(task, 'init') and 'runtimeId' not in stopped['containers'][0]
    empty(owner)


def test_pending_dependency_survives_removing_and_restoring_service_modules(runtime, emulator):
    import requests
    ecs_binary = os.environ.get('AWS_MOCK_ECS_ONLY_BINARY')
    s3_binary = os.environ.get('AWS_MOCK_S3_BINARY')
    if not ecs_binary or not s3_binary:
        pytest.skip('Set AWS_MOCK_ECS_ONLY_BINARY and AWS_MOCK_S3_BINARY for module switching')
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn = pair(api); task = waiting(api, arn)
    source = native(task, 'init')
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=s3_binary)
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'s3': 'running'}
    docker('exec', source, 'touch', '/healthy')
    until(lambda: json.loads(docker('inspect', source))[0]['State']['Health']['Status'] == 'healthy')
    assert len(docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()) == 1
    with sqlite3.connect(database) as db:
        saved = json.loads(db.execute('SELECT document FROM ecs_tasks').fetchone()[0])
        assert saved['lastStatus'] == 'PENDING' and 'runtimeId' not in saved['containers'][0]
    process.kill(); process.wait(timeout=15)
    emulator(executable=ecs_binary)
    restored = wait(api, arn, 'RUNNING')
    assert native(restored, 'init') == source
    stop(api, arn, owner)

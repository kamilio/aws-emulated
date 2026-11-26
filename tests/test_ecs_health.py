import json
import os
import sqlite3
import time
import uuid

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, definition, start
from test_ecs_runtime import IMAGE, docker, empty, runtime, wait
from test_ecs_logs import failure, until
from test_ecs_services import service, describe, settled
from test_ecs_service_runtime import running

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')
CHECK = ['CMD', 'python3', '-c', 'import os,sys;sys.exit(not os.path.exists("/healthy"))']


def container(name='app', initial=True, **kwargs):
    code = ('open("/healthy","w").close();' if initial else '') + 'import time;time.sleep(600)'
    return dict({'name': name, 'image': IMAGE, 'entryPoint': ['python3', '-c'], 'command': [code], 'memory': 64, 'stopTimeout': 2, 'healthCheck': {'command': CHECK, 'interval': 5, 'timeout': 2, 'retries': 1}}, **kwargs)


def status(api, arn, health):
    def check():
        task = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        return task if task['healthStatus'] == health else None
    return until(check, timeout=45)


def native(task, name='app'):
    return next(v['runtimeId'] for v in task['containers'] if v['name'] == name)


def stop(api, arn, owner):
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED'); empty(owner)


def test_health_validation_preserves_definition_revisions(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint)
    invalid = [{'command': []}, {'command': ['NONE', 'true']}, {'command': ['CMD', '']}, {'command': ['CMD', 'a\0b']}]
    for field, values in [('interval', [0, 4, 301]), ('timeout', [1, 61]), ('retries', [0, 11]), ('startPeriod', [-1, 301])]:
        invalid.extend(dict(command=CHECK, **{field: value}) for value in values)
    for check in invalid:
        with pytest.raises(ClientError): definition(api, containerDefinitions=[container(healthCheck=check)])
    assert definition(api, containerDefinitions=[container()])['revision'] == 1
    api.create_cluster(clusterName='app')
    for grace in [-1, 2147483648]:
        with pytest.raises(ClientError): service(api, healthCheckGracePeriodSeconds=grace)
    assert api.list_services(cluster='app')['serviceArns'] == []
    empty(owner)


def test_native_commands_start_period_recovery_and_standalone_unhealthy_tasks(runtime, emulator):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    command = ['CMD', 'python3', '-c', 'import os,sys;sys.exit(not(os.path.exists("/healthy") and sys.argv[1]=="$HOME"))', '$HOME']
    check = {'command': command, 'interval': 5, 'timeout': 2, 'retries': 1, 'startPeriod': 60}
    definition(api, containerDefinitions=[container(initial=False, healthCheck=check)])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING'); name = native(task)
    actual = json.loads(docker('inspect', name))[0]['Config']['Healthcheck']
    assert actual['Test'] == command
    assert (actual['Interval'], actual['Timeout'], actual['Retries'], actual['StartPeriod']) == (5_000_000_000, 2_000_000_000, 1, 60_000_000_000)
    until(lambda: json.loads(docker('inspect', name))[0]['State']['Health']['Log'])
    assert status(api, arn, 'UNKNOWN')['lastStatus'] == 'RUNNING'
    docker('exec', name, 'touch', '/healthy'); status(api, arn, 'HEALTHY')
    docker('exec', name, 'rm', '/healthy')
    bad = status(api, arn, 'UNHEALTHY')
    assert bad['lastStatus'] == 'RUNNING' and time.time() - bad['startedAt'].timestamp() < 60
    process.kill(); process.wait(timeout=15)
    docker('exec', name, 'touch', '/healthy')
    until(lambda: json.loads(docker('inspect', name))[0]['State']['Health']['Status'] == 'healthy')
    start(emulator)
    assert native(status(api, arn, 'HEALTHY')) == name
    stop(api, arn, owner)


def test_task_health_uses_only_essential_containers_with_checks(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    unchecked = container('unchecked'); del unchecked['healthCheck']
    definition(api, containerDefinitions=[
        container('first', healthCheck={'command': ['CMD-SHELL', 'test -f /healthy'], 'interval': 5, 'timeout': 2, 'retries': 1}),
        container('second', initial=False, healthCheck={'command': CHECK, 'interval': 5, 'timeout': 2, 'retries': 1, 'startPeriod': 60}),
        container('sidecar', initial=False, essential=False), unchecked,
    ])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING')
    def ready():
        result = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        states = {v['name']: v['healthStatus'] for v in result['containers']}
        return result if states == {'first': 'HEALTHY', 'second': 'UNKNOWN', 'sidecar': 'UNHEALTHY', 'unchecked': 'UNKNOWN'} else None
    assert until(ready)['healthStatus'] == 'UNKNOWN'
    docker('exec', native(task, 'second'), 'touch', '/healthy'); status(api, arn, 'HEALTHY')
    docker('exec', native(task, 'first'), 'rm', '/healthy'); status(api, arn, 'UNHEALTHY')
    stop(api, arn, owner)


@pytest.mark.parametrize('maximum', [100, 200])
def test_service_grace_period_health_replacement_and_crash_adoption(runtime, emulator, maximum):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, containerDefinitions=[container()])
    created = service(api, desiredCount=1, healthCheckGracePeriodSeconds=120, deploymentConfiguration={'maximumPercent': maximum, 'minimumHealthyPercent': 100})
    settled(api)
    first = running(api)[0]; arn = first['taskArn']
    assert first['healthStatus'] == 'HEALTHY'
    docker('exec', native(first), 'rm', '/healthy'); status(api, arn, 'UNHEALTHY')
    assert [v['taskArn'] for v in running(api)] == [arn]
    updated = api.update_service(cluster='app', service='web', healthCheckGracePeriodSeconds=0)['service']
    assert updated['deployments'][0]['id'] == created['deployments'][0]['id']
    if maximum == 200:
        tasks = until(lambda: values if len(values := running(api)) == 2 and all(v['lastStatus'] == 'RUNNING' for v in values) else None)
        replacement = next(v for v in tasks if v['taskArn'] != arn)
        assert replacement['healthStatus'] == 'UNKNOWN'
        assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['desiredStatus'] == 'RUNNING'
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'ServiceSchedulerInitiated' and stopped['stoppedReason'] == 'Task failed container health checks'
    doc = settled(api)
    replacement = running(api)[0]
    assert replacement['taskArn'] != arn and replacement['healthStatus'] == 'HEALTHY'
    if maximum == 100: assert replacement['createdAt'] >= stopped['stoppedAt']
    assert doc['deployments'][0]['failedTasks'] == 1
    process.kill(); process.wait(timeout=15); start(emulator); settled(api)
    assert native(running(api)[0]) == native(replacement)
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True); empty(owner)


def test_rolling_update_waits_for_replacement_health_before_draining_next_task(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, containerDefinitions=[container()])
    service(api, desiredCount=2, deploymentConfiguration={'maximumPercent': 100, 'minimumHealthyPercent': 50}); settled(api)
    original = {v['taskArn'] for v in running(api)}
    value = definition(api, containerDefinitions=[container(initial=False, healthCheck={'command': CHECK, 'interval': 5, 'timeout': 2, 'retries': 1, 'startPeriod': 120})])
    api.update_service(cluster='app', service='web', taskDefinition=value['taskDefinitionArn'])
    def partial():
        values = running(api)
        return values if len(values) == 2 and len(original.intersection(v['taskArn'] for v in values)) == 1 and all(v['lastStatus'] == 'RUNNING' for v in values) else None
    tasks = until(partial)
    first = next(v for v in tasks if v['taskArn'] not in original)
    until(lambda: json.loads(docker('inspect', native(first)))[0]['State']['Health']['Log'])
    assert {v['taskArn'] for v in running(api)} == {v['taskArn'] for v in tasks}
    assert describe(api)['deployments'][0]['rolloutState'] == 'IN_PROGRESS'
    docker('exec', native(first), 'touch', '/healthy'); status(api, first['taskArn'], 'HEALTHY')
    def last():
        values = running(api)
        return values if len(values) == 2 and not original.intersection(v['taskArn'] for v in values) and all(v['lastStatus'] == 'RUNNING' for v in values) else None
    tasks = until(last)
    second = next(v for v in tasks if v['taskArn'] != first['taskArn'])
    docker('exec', native(second), 'touch', '/healthy'); settled(api)
    assert all(v['healthStatus'] == 'HEALTHY' for v in running(api))
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True); empty(owner)


def test_service_without_checks_waits_forty_seconds_across_restart(runtime, emulator):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    value = container(); del value['healthCheck']
    definition(api, containerDefinitions=[value]); service(api, desiredCount=1)
    task = until(lambda: values[0] if (values := running(api)) and values[0]['lastStatus'] == 'RUNNING' else None)
    assert task['healthStatus'] == 'UNKNOWN'
    assert describe(api)['deployments'][0]['rolloutState'] == 'IN_PROGRESS'
    process.kill(); process.wait(timeout=15); start(emulator)
    settled(api)
    restored = running(api)[0]
    assert native(restored) == native(task) and restored['startedAt'] == task['startedAt']
    assert time.time() - task['startedAt'].timestamp() >= 40
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True); empty(owner)


def test_health_write_failure_recovers_without_resetting_native_checker(runtime, emulator):
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, containerDefinitions=[container()])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_health BEFORE UPDATE OF document ON ecs_tasks WHEN json_extract(NEW.document,'$.healthStatus')='HEALTHY' BEGIN SELECT RAISE(FAIL,'injected health write failure'); END")
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING'); failure(database, 'injected health write failure')
    assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['healthStatus'] == 'UNKNOWN'
    assert json.loads(docker('inspect', native(task)))[0]['State']['Health']['Status'] == 'healthy'
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_health')
    start(emulator)
    assert native(status(api, arn, 'HEALTHY')) == native(task)
    stop(api, arn, owner)


def test_image_only_health_is_ignored_and_definition_health_overrides_it(runtime):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    image = 'aws-emulated-health-' + uuid.uuid4().hex + ':latest'
    source = docker('create', '--label', 'aws-emulated.ecs.owner=' + owner, IMAGE).strip()
    try:
        docker('commit', '--change', 'HEALTHCHECK --interval=5s --timeout=2s --retries=1 --start-period=5s CMD ["python3","-c","raise SystemExit(1)"]', source, image)
        docker('rm', '-v', source)
        value = container(image=image); del value['healthCheck']
        definition(api, containerDefinitions=[value])
        arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
        first = wait(api, arn, 'RUNNING')
        until(lambda: json.loads(docker('inspect', native(first)))[0]['State']['Health']['Status'] == 'unhealthy')
        assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['healthStatus'] == 'UNKNOWN'
        definition(api, containerDefinitions=[container(image=image, healthCheck={'command': CHECK})])
        other = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
        second = status(api, other, 'HEALTHY')
        config = json.loads(docker('inspect', native(second)))[0]['Config']['Healthcheck']
        assert config['Test'] == CHECK
        assert (config['Interval'], config['Timeout'], config['Retries']) == (30_000_000_000, 5_000_000_000, 3)
        # Docker merges a zero start period with the image's value.
        assert config['StartPeriod'] == 5_000_000_000
        for task_arn in [arn, other]: api.stop_task(cluster='app', task=task_arn); wait(api, task_arn, 'STOPPED')
        empty(owner)
    finally:
        process.terminate(); process.wait(timeout=15)
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if ids: docker('rm', '-fv', *ids)
        if docker('images', '-q', image).strip(): docker('rmi', image)


def test_health_service_recovers_through_s3_only_and_ecs_only_builds(runtime, emulator):
    import requests
    ecs_binary = os.environ.get('AWS_MOCK_ECS_ONLY_BINARY')
    s3_binary = os.environ.get('AWS_MOCK_S3_BINARY')
    if not ecs_binary or not s3_binary:
        pytest.skip('Set AWS_MOCK_ECS_ONLY_BINARY and AWS_MOCK_S3_BINARY to test module switching')
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, containerDefinitions=[container()]); service(api, desiredCount=1); settled(api)
    first = running(api)[0]
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=s3_binary)
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'s3': 'running'}
    docker('exec', native(first), 'rm', '/healthy')
    until(lambda: json.loads(docker('inspect', native(first)))[0]['State']['Health']['Status'] == 'unhealthy')
    with sqlite3.connect(database) as db:
        saved = json.loads(db.execute('SELECT document FROM ecs_tasks').fetchone()[0])
        assert saved['healthStatus'] == 'HEALTHY' and saved['desiredStatus'] == 'RUNNING'
    process.kill(); process.wait(timeout=15)
    emulator(executable=ecs_binary)
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'ecs': 'running'}
    stopped = wait(api, first['taskArn'], 'STOPPED')
    assert stopped['stoppedReason'] == 'Task failed container health checks'
    settled(api)
    replacement = running(api)[0]
    assert replacement['taskArn'] != first['taskArn'] and replacement['healthStatus'] == 'HEALTHY'
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True); empty(owner)

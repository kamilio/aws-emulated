import hashlib
import json
import os
import sqlite3
import subprocess
import time

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start, definition

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Set AWS_MOCK_TEST_ECS=1 with a reachable Docker daemon and the Python 3.11 Lambda image')
IMAGE = 'public.ecr.aws/lambda/python:3.11'
SERVER = '''import http.server,json,os
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  self.send_response(200);self.end_headers();self.wfile.write(json.dumps({'environment':os.getenv('ENVIRONMENT'),'pid':os.getpid()}).encode())
http.server.HTTPServer(('0.0.0.0',8080),Handler).serve_forever()
'''


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True, stderr=subprocess.STDOUT, timeout=30)


@pytest.fixture
def runtime(emulator):
    process, endpoint, database = start(emulator)
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    try:
        yield process, endpoint, database, owner
    finally:
        emulator.stop()
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if ids: docker('rm', '-fv', *ids)
        networks = docker('network', 'ls', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if networks: docker('network', 'rm', *networks)
        volumes = docker('volume', 'ls', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if volumes: docker('volume', 'rm', *volumes)


def wait(api, arn, status, cluster='app'):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        task = api.describe_tasks(cluster=cluster, tasks=[arn], include=['TAGS'])['tasks'][0]
        if task['lastStatus'] == status: return task
        if status == 'RUNNING': assert task['lastStatus'] != 'STOPPED', task
        time.sleep(.1)
    raise AssertionError(task)


def empty(owner):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if not ids: return
        time.sleep(.1)
    raise AssertionError(ids)


def app(api, **kwargs):
    return definition(api, cpu='256', memory='128', tags=[{'key': 'component', 'value': 'web'}], containerDefinitions=[{'name': 'web', 'image': IMAGE, 'entryPoint': ['python3', '-u', '-c'], 'command': [SERVER], 'memory': 64, 'cpu': 128, 'stopTimeout': 2, 'environment': [{'name': 'ENVIRONMENT', 'value': 'original'}], 'portMappings': [{'containerPort': 8080}]}], **kwargs)


def test_real_container_http_overrides_replay_crash_adoption_and_cleanup(runtime, emulator):
    process, endpoint, database, owner = runtime
    api = client(endpoint)
    cluster = api.create_cluster(clusterName='app')['cluster']['clusterArn']
    task_definition = app(api)
    request = dict(cluster=cluster, taskDefinition=task_definition['taskDefinitionArn'], clientToken='stable-request', propagateTags='TASK_DEFINITION', tags=[{'key': 'owner', 'value': 'dev'}], overrides={'containerOverrides': [{'name': 'web', 'environment': [{'name': 'ENVIRONMENT', 'value': 'overridden'}]}]})
    arn = api.run_task(**request)['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING')
    native = task['containers'][0]['runtimeId']
    response = json.loads(docker('exec', native, 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())"))
    assert response == {'environment': 'overridden', 'pid': 1}
    actual = json.loads(docker('inspect', native))[0]
    assert actual['HostConfig']['Memory'] == 64 * 1024 * 1024
    assert task['containers'][0]['memory'] == '64'
    assert actual['HostConfig']['CpuShares'] == 128
    assert actual['HostConfig']['NanoCpus'] == 250000000
    assert task['containers'][0]['networkBindings'][0]['containerPort'] == 8080
    assert task['containers'][0]['networkBindings'][0]['hostPort'] > 0
    assert {v['key']: v['value'] for v in task['tags']} == {'component': 'web', 'owner': 'dev'}
    assert api.describe_clusters(clusters=[cluster])['clusters'][0]['runningTasksCount'] == 1
    with pytest.raises(ClientError) as error: api.delete_cluster(cluster=cluster)
    assert error.value.response['Error']['Code'] == 'ClusterContainsTasksException'
    api.deregister_task_definition(taskDefinition=task_definition['taskDefinitionArn'])
    assert api.run_task(**request)['tasks'][0]['taskArn'] == arn
    with pytest.raises(ClientError) as error: api.run_task(**dict(request, count=2))
    assert error.value.response['Error']['Code'] == 'ConflictException'
    api.tag_resource(resourceArn=arn, tags=[{'key': 'owner', 'value': 'updated'}])
    process.kill(); process.wait(timeout=15); process, _, _ = start(emulator)
    restored = wait(api, arn, 'RUNNING')
    assert restored['containers'][0]['runtimeId'] == native
    assert api.run_task(**request)['tasks'][0]['taskArn'] == arn
    assert len(docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()) == 1
    assert {v['key']: v['value'] for v in api.list_tags_for_resource(resourceArn=arn)['tags']}['owner'] == 'updated'
    api.delete_task_definitions(taskDefinitions=[task_definition['taskDefinitionArn']])
    assert api.describe_task_definition(taskDefinition=task_definition['taskDefinitionArn'])['taskDefinition']['status'] == 'DELETE_IN_PROGRESS'
    api.stop_task(cluster=cluster, task=arn.rsplit('/', 1)[1], reason='development finished')
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'UserInitiated' and stopped['stoppedReason'] == 'development finished'
    assert stopped['containers'][0]['lastStatus'] == 'STOPPED'
    assert 'exitCode' in stopped['containers'][0]
    empty(owner)
    with pytest.raises(ClientError): api.describe_task_definition(taskDefinition=task_definition['taskDefinitionArn'])
    assert api.list_tasks(cluster=cluster)['taskArns'] == []
    assert api.list_tasks(cluster=cluster, desiredStatus='STOPPED')['taskArns'] == [arn]
    assert api.describe_clusters(clusters=[cluster])['clusters'][0]['runningTasksCount'] == 0
    api.delete_cluster(cluster=cluster)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_requests WHERE cluster=?', [cluster]).fetchone()[0] == 0


def test_essential_exit_stops_other_containers_and_persists_exit_codes(runtime, emulator):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    value = definition(api, containerDefinitions=[
        {'name': 'sidecar', 'image': IMAGE, 'entryPoint': ['python3', '-c'], 'command': ['import time;time.sleep(120)'], 'memory': 64, 'essential': False},
        {'name': 'failure', 'image': IMAGE, 'entryPoint': ['python3', '-c'], 'command': ['raise SystemExit(17)'], 'memory': 64},
    ])
    arn = api.run_task(cluster='app', taskDefinition=value['taskDefinitionArn'])['tasks'][0]['taskArn']
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'EssentialContainerExited'
    assert stopped['createdAt'] <= stopped['startedAt'] <= stopped['stoppedAt']
    containers = {v['name']: v for v in stopped['containers']}
    assert containers['failure']['exitCode'] == 17
    assert containers['sidecar']['lastStatus'] == 'STOPPED'
    empty(owner)
    process.kill(); process.wait(timeout=15); start(emulator)
    assert wait(api, arn, 'STOPPED')['containers'] == stopped['containers']


def test_task_isolation_lists_invalid_overrides_and_definition_snapshot(runtime):
    _, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); api.create_cluster(clusterName='other')
    value = app(api)
    for overrides in [{'containerOverrides': [{'name': 'missing'}]}, {'containerOverrides': [{'name': 'web', 'memory': -1}]}]:
        with pytest.raises(ClientError): api.run_task(cluster='app', taskDefinition='app', overrides=overrides)
    with pytest.raises(ClientError): api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE')
    assert api.list_tasks(cluster='app')['taskArns'] == []
    tasks = api.run_task(cluster='app', taskDefinition='app', count=2, startedBy='development', clientToken='family-replay')['tasks']
    arns = [v['taskArn'] for v in tasks]
    for arn in arns: wait(api, arn, 'RUNNING')
    app(api)  # New revision must not change running task snapshots.
    assert [v['taskArn'] for v in api.run_task(cluster='app', taskDefinition='app', count=2, startedBy='development', clientToken='family-replay')['tasks']] == arns
    first = api.list_tasks(cluster='app', family='app', maxResults=1)
    assert len(first['taskArns']) == 1
    assert len(api.list_tasks(cluster='app', family='app', nextToken=first['nextToken'])['taskArns']) == 1
    assert len(api.list_tasks(cluster='app', startedBy='development')['taskArns']) == 2
    assert api.describe_tasks(cluster='other', tasks=arns)['tasks'] == []
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        other.create_cluster(clusterName='app')
        assert other.describe_tasks(cluster='app', tasks=arns)['tasks'] == []
        with pytest.raises(ClientError): other.stop_task(cluster='app', task=arns[0])
    with sqlite3.connect(database) as db:
        assert {json.loads(v[0])['definition']['revision'] for v in db.execute('SELECT internal FROM ecs_tasks')} == {1}
    for arn in arns: api.stop_task(cluster='app', task=arn)
    for arn in arns: wait(api, arn, 'STOPPED')
    empty(owner)


def test_completion_write_failure_crash_recovers_same_native_container(runtime, emulator):
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); app(api)
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_task_running BEFORE UPDATE OF document ON ecs_tasks
            WHEN json_extract(NEW.document,'$.lastStatus')='RUNNING'
            BEGIN SELECT RAISE(FAIL,'injected ECS running write failure'); END""")
    arn = api.run_task(cluster='app', taskDefinition='app', clientToken='recover')['tasks'][0]['taskArn']
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if 'injected ECS running write failure' in database.with_name('server.log').read_text(): break
        time.sleep(.1)
    else: raise AssertionError('Worker did not reach the injected failure')
    before = docker('ps', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
    assert len(before) == 1
    assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['lastStatus'] == 'PENDING'
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_task_running')
    start(emulator)
    restored = wait(api, arn, 'RUNNING')
    assert restored['containers'][0]['runtimeId'].startswith(before[0])
    from datetime import datetime
    native_start = json.loads(docker('inspect', before[0]))[0]['State']['StartedAt']
    assert abs(restored['startedAt'].timestamp() - datetime.fromisoformat(native_start.replace('Z', '+00:00')).timestamp()) < .001
    assert api.run_task(cluster='app', taskDefinition='app', clientToken='recover')['tasks'][0]['taskArn'] == arn
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED'); empty(owner)


def test_stop_during_docker_create_never_starts_created_container(emulator, tmp_path, monkeypatch):
    import shutil
    import sys
    marker = tmp_path / 'create-started'; gate = tmp_path / 'create-gate'; gate.touch()
    wrapper = tmp_path / 'docker-gated'
    executable = shutil.which('docker')
    wrapper.write_text(f'''#!{sys.executable}
import os,sys,time
from pathlib import Path
if sys.argv[1:]==['system','dial-stdio']:
 Path({str(marker)!r}).touch()
 while Path({str(gate)!r}).exists(): time.sleep(.05)
if sys.argv[1]=='start': Path({str(tmp_path/'unexpected-start')!r}).touch()
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o755); monkeypatch.setenv('AWS_MOCK_DOCKER', str(wrapper))
    process, endpoint, database = start(emulator)
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    api = client(endpoint); api.create_cluster(clusterName='app'); app(api)
    try:
        arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and not marker.exists(): time.sleep(.05)
        assert marker.exists()
        api.stop_task(cluster='app', task=arn, reason='cancelled before start')
        gate.unlink()
        stopped = wait(api, arn, 'STOPPED')
        assert stopped['stoppedReason'] == 'cancelled before start'
        assert not (tmp_path/'unexpected-start').exists()
        empty(owner)
    finally:
        gate.unlink(missing_ok=True)
        process.terminate(); process.wait(timeout=20)
        ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
        if ids: docker('rm', '-fv', *ids)


def test_failed_container_creation_reports_reason_and_leaves_no_native_resources(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    value = definition(api, containerDefinitions=[{'name': 'invalid', 'image': 'INVALID///image', 'memory': 64}])
    arn = api.run_task(cluster='app', taskDefinition=value['taskDefinitionArn'])['tasks'][0]['taskArn']
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'TaskFailedToStart'
    assert 'invalid reference format' in stopped['stoppedReason'].lower()
    assert stopped['containers'][0]['lastStatus'] == 'STOPPED'
    empty(owner)


def test_switching_to_s3_only_keeps_task_data_and_adopts_containers_when_ecs_returns(runtime, emulator):
    import requests
    binary = os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_S3_BINARY to test feature switching')
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); app(api)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'s3': 'running'}
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone()[0] == 1
    assert json.loads(docker('inspect', native))[0]['State']['Running'] is True
    process.kill(); process.wait(timeout=15); start(emulator)
    assert wait(api, arn, 'RUNNING')['containers'][0]['runtimeId'] == native
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED'); empty(owner)


@pytest.mark.parametrize('mode', ['host', 'none'])
def test_native_host_and_disabled_network_modes(runtime, mode):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    port = 38387
    value = definition(api, networkMode=mode, containerDefinitions=[{'name': 'web', 'image': IMAGE, 'entryPoint': ['python3', '-c'], 'command': [SERVER.replace('8080', str(port))], 'memory': 64, 'portMappings': [{'containerPort': port}] if mode == 'host' else []}])
    arn = api.run_task(cluster='app', taskDefinition=value['taskDefinitionArn'])['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING')
    native = task['containers'][0]['runtimeId']
    assert json.loads(docker('inspect', native))[0]['HostConfig']['NetworkMode'] == mode
    result = docker('exec', native, 'python3', '-c', f"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:{port}').status)")
    assert result.strip() == '200'
    if mode == 'host':
        assert task['containers'][0]['networkBindings'] == [{'bindIP': '0.0.0.0', 'containerPort': port, 'hostPort': port, 'protocol': 'tcp'}]
    else:
        assert task['containers'][0]['networkBindings'] == []
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED'); empty(owner)

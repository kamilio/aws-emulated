import json
import os
import sqlite3
import subprocess
import uuid

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, definition, start
from test_ecs_dependencies import container, dependency
from test_ecs_health import native
from test_ecs_logs import until
from test_ecs_runtime import IMAGE, docker, runtime, wait

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')


def mount(name='data', path='/data', readonly=False):
    return {'sourceVolume': name, 'containerPath': path, 'readOnly': readonly}


def volumes(owner):
    return docker('volume', 'ls', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()


def stop(api, arn, owner):
    api.stop_task(cluster='app', task=arn)
    task = wait(api, arn, 'STOPPED')
    until(lambda: not docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).strip() and not volumes(owner))
    return task


def run(api, **kwargs):
    definition(api, **kwargs)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    return arn, wait(api, arn, 'RUNNING')


def read(task, path='/data/value', name='app'):
    return docker('exec', native(task, name), 'cat', path).strip()


@pytest.mark.parametrize('config', [{}, {'host': {}}, {'dockerVolumeConfiguration': {'scope': 'task', 'driver': 'local', 'labels': {'purpose': 'test'}}}])
@pytest.mark.parametrize('inherit', [False, True])
def test_init_files_readonly_mounts_crash_adoption_and_task_cleanup(runtime, emulator, config, inherit):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    app = container('app', dependsOn=dependency('init', 'SUCCESS'))
    if inherit: app['volumesFrom'] = [{'sourceContainer': 'init', 'readOnly': True}]
    else: app['mountPoints'] = [mount(readonly=True)]
    arn, task = run(api, volumes=[dict(name='data', **config)], containerDefinitions=[
        app, container('init', "open('/data/value','w').write('initialized')", essential=False, mountPoints=[mount()])])
    assert read(task) == 'initialized'
    with pytest.raises(subprocess.CalledProcessError): docker('exec', native(task), 'touch', '/data/forbidden')
    ids = [c['runtimeId'] for c in task['containers']]
    names = volumes(owner); assert len(names) == 1
    info = json.loads(docker('volume', 'inspect', names[0]))[0]
    assert info['Labels']['aws-emulated.ecs.task'] == arn
    if 'dockerVolumeConfiguration' in config: assert info['Labels']['purpose'] == 'test'
    process.kill(); process.wait(timeout=15); start(emulator)
    restored = wait(api, arn, 'RUNNING')
    assert [c['runtimeId'] for c in restored['containers']] == ids
    assert read(restored) == 'initialized' and volumes(owner) == names
    stop(api, arn, owner)


def test_volumes_from_implies_source_creation_and_preserves_image_copyup(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn, task = run(api, volumes=[{'name': 'data'}], containerDefinitions=[
        container('app', volumesFrom=[{'sourceContainer': 'source', 'readOnly': True}]),
        container('source', mountPoints=[mount(path='/var/runtime')]),
    ])
    assert read(task, '/var/runtime/bootstrap').startswith('#!')
    source = json.loads(docker('inspect', native(task, 'source')))[0]
    app = json.loads(docker('inspect', native(task)))[0]
    assert source['Created'] < app['Created']
    assert next(m for m in app['Mounts'] if m['Destination'] == '/var/runtime')['RW'] is False
    stop(api, arn, owner)


@pytest.mark.parametrize('preexisting', [False, True])
def test_shared_volumes_use_literal_name_and_retain_data(runtime, preexisting):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    name = 'aws-emulated-test-' + uuid.uuid4().hex
    config = {'scope': 'shared', 'autoprovision': not preexisting, 'driver': 'local', 'labels': {'purpose': 'requested'}}
    if preexisting: docker('volume', 'create', '--label', 'purpose=original', name)
    try:
        arn, task = run(api, volumes=[{'name': name, 'dockerVolumeConfiguration': config}], containerDefinitions=[container('app', mountPoints=[mount(name)])])
        docker('exec', native(task), 'sh', '-c', 'echo retained > /data/value')
        stop(api, arn, owner)
        info = json.loads(docker('volume', 'inspect', name))[0]
        assert info['Labels'] == {'purpose': 'original' if preexisting else 'requested'}
        arn, task = run(api, volumes=[{'name': name, 'dockerVolumeConfiguration': {'scope': 'shared'}}], containerDefinitions=[container('app', mountPoints=[mount(name)])])
        assert read(task) == 'retained'
        stop(api, arn, owner)
    finally:
        docker('volume', 'rm', name)


@pytest.mark.parametrize('suffix', ['', ',comma', ':colon'])
def test_host_directory_is_created_on_docker_host_and_never_deleted(runtime, suffix):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    # This is a path inside the Docker VM, not on the emulator client machine.
    path = '/var/lib/aws-emulated-volume-test-' + uuid.uuid4().hex + suffix
    try:
        if ':' in suffix:
            # Docker's legacy bind syntax cannot represent colons. Structured
            # mounts still support an existing path on older Engine versions.
            docker('run', '--rm', '--mount', 'type=bind,source=/var/lib,target=/host', '--entrypoint', 'mkdir', IMAGE, '/host/' + path.rsplit('/', 1)[1])
        arn, task = run(api, volumes=[{'name': 'data', 'host': {'sourcePath': path}}], containerDefinitions=[container('app', mountPoints=[mount()])])
        docker('exec', native(task), 'sh', '-c', 'echo persistent > /data/value')
        stop(api, arn, owner)
        arn, task = run(api, volumes=[{'name': 'data', 'host': {'sourcePath': path}}], containerDefinitions=[container('app', mountPoints=[mount(readonly=True)])])
        assert read(task) == 'persistent'
        actual = json.loads(docker('inspect', native(task)))[0]['Mounts']
        assert any(v['Source'] == path and v['Destination'] == '/data' and not v['RW'] for v in actual)
        stop(api, arn, owner)
    finally:
        docker('run', '--rm', '--mount', 'type=bind,source=/var/lib,target=/host', '--entrypoint', 'rm', IMAGE, '-rf', '/host/' + path.rsplit('/', 1)[1])


def test_missing_shared_volume_fails_and_cleans_prepared_task_volumes(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    name = 'aws-emulated-missing-' + uuid.uuid4().hex
    definition(api, volumes=[{'name': 'data'}, {'name': name, 'dockerVolumeConfiguration': {'scope': 'shared'}}], containerDefinitions=[container('app', mountPoints=[mount()])])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'STOPPED')
    assert task['stopCode'] == 'TaskFailedToStart' and 'does not exist' in task['stoppedReason']
    assert 'runtimeId' not in task['containers'][0]
    until(lambda: not volumes(owner))


def test_failed_container_creation_cleans_owned_volumes(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, volumes=[{'name': 'data'}], containerDefinitions=[container('app', entryPoint=['/nonexistent-entrypoint'], mountPoints=[mount()])])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'STOPPED'); assert task['stopCode'] == 'TaskFailedToStart'
    until(lambda: not volumes(owner))


def test_volumes_are_isolated_between_tasks_and_accounts(runtime):
    _, endpoint, _, owner = runtime
    pairs = []
    for account in ['000000000000', '111111111111']:
        api = client(endpoint, account=account); api.create_cluster(clusterName='app')
        definition(api, volumes=[{'name': 'data'}], containerDefinitions=[container('app', mountPoints=[mount()])])
        for index in range(2):
            arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
            task = wait(api, arn, 'RUNNING'); value = account + '-' + str(index)
            docker('exec', native(task), 'sh', '-c', 'test ! -f /data/value && echo ' + value + ' > /data/value')
            pairs.append((api, arn, task, value))
    assert len(volumes(owner)) == 4
    for api, arn, task, value in pairs:
        assert read(task) == value
        api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED')
    until(lambda: not volumes(owner))


def test_invalid_mounts_and_dependency_cycles_reject_registration_atomically(runtime):
    _, endpoint, _, _ = runtime
    api = client(endpoint)
    invalid = [
        {'volumes': [{'name': 'data'}, {'name': 'data'}]},
        {'volumes': [{'name': 'bad.name'}]},
        {'volumes': [{'name': 'data', 'host': {'sourcePath': 'relative'}}]},
        {'volumes': [{'name': 'data', 'host': {}, 'dockerVolumeConfiguration': {'scope': 'task'}}]},
        {'volumes': [{'name': 'data', 'dockerVolumeConfiguration': {'scope': 'wrong'}}]},
        {'volumes': [{'name': 'data', 'dockerVolumeConfiguration': {'scope': 'task', 'autoprovision': True}}]},
        {'volumes': [{'name': 'data', 'dockerVolumeConfiguration': {'labels': {'aws-emulated.ecs.owner': 'fake'}}}]},
        {'containerDefinitions': [container('app', mountPoints=[mount('missing')])]},
        {'containerDefinitions': [container('app', mountPoints=[mount(path='relative')])]},
        {'containerDefinitions': [container('app', mountPoints=[mount(path='/')])]},
        {'containerDefinitions': [container('app', mountPoints=[mount(), mount(path='/data/')])]},
        {'containerDefinitions': [container('app', volumesFrom=[{'sourceContainer': 'missing'}])]},
        {'containerDefinitions': [container('app', volumesFrom=[{'sourceContainer': 'app'}])]},
        {'containerDefinitions': [container('app', volumesFrom=[{'sourceContainer': 'source'}]), container('source', dependsOn=dependency('app', 'START'))]},
        {'networkMode': 'awsvpc', 'cpu': '256', 'memory': '512', 'requiresCompatibilities': ['FARGATE'], 'volumes': [{'name': 'data', 'host': {'sourcePath': '/host'}}]},
        {'networkMode': 'awsvpc', 'cpu': '256', 'memory': '512', 'requiresCompatibilities': ['FARGATE'], 'volumes': [{'name': 'data', 'dockerVolumeConfiguration': {'scope': 'task'}}]},
    ]
    for change in invalid:
        request = dict(volumes=[{'name': 'data'}], containerDefinitions=[container('app', mountPoints=[mount()])]); request.update(change)
        with pytest.raises(ClientError) as error: definition(api, **request)
        assert error.value.response['Error']['Code'] == 'InvalidParameterException', change
    assert api.list_task_definitions()['taskDefinitionArns'] == []


def test_native_files_survive_failed_initial_task_write(runtime, emulator):
    from test_ecs_logs import failure
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_task BEFORE UPDATE OF document ON ecs_tasks BEGIN SELECT RAISE(FAIL,'injected task volume write failure'); END")
    definition(api, volumes=[{'name': 'data'}], containerDefinitions=[container('app', "import time;open('/data/value','a').write('once');time.sleep(600)", mountPoints=[mount()])])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    failure(database, 'injected task volume write failure')
    process.kill(); process.wait(timeout=15)
    ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
    assert len(ids) == 1
    assert docker('exec', ids[0], 'cat', '/data/value') == 'once'
    original = volumes(owner); assert len(original) == 1
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_task')
    start(emulator)
    task = wait(api, arn, 'RUNNING')
    assert native(task).startswith(ids[0]) and read(task) == 'once'
    assert volumes(owner) == original
    stop(api, arn, owner)


def test_foreign_volume_collision_fails_without_deleting_foreign_data(runtime, emulator):
    from test_ecs_logs import failure
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_task BEFORE UPDATE OF document ON ecs_tasks BEGIN SELECT RAISE(FAIL,'volume collision setup'); END")
    definition(api, volumes=[{'name': 'data'}], containerDefinitions=[container('app', mountPoints=[mount()])])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    failure(database, 'volume collision setup')
    process.kill(); process.wait(timeout=15)
    ids = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
    name, = volumes(owner)
    docker('rm', '-fv', *ids); docker('volume', 'rm', name)
    docker('volume', 'create', '--label', 'caller=external', name)
    docker('run', '--rm', '-v', name + ':/data', '--entrypoint', 'sh', IMAGE, '-c', 'echo external > /data/value')
    try:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_task')
        start(emulator)
        task = wait(api, arn, 'STOPPED')
        assert task['stopCode'] == 'TaskFailedToStart' and 'another owner' in task['stoppedReason']
        def cleaned():
            with sqlite3.connect(database) as db: return db.execute("SELECT json_extract(internal,'$.cleaned') FROM ecs_tasks").fetchone()[0] == 1
        until(cleaned)
        assert docker('run', '--rm', '-v', name + ':/data', '--entrypoint', 'cat', IMAGE, '/data/value').strip() == 'external'
        assert json.loads(docker('volume', 'inspect', name))[0]['Labels'] == {'caller': 'external'}
    finally:
        docker('volume', 'rm', name)


def test_interrupted_cleanup_does_not_recreate_or_leak_task_volumes(runtime, emulator):
    from test_ecs_logs import failure
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    arn, _ = run(api, volumes=[{'name': 'data'}], containerDefinitions=[container('app', mountPoints=[mount()])])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cleanup BEFORE UPDATE OF internal ON ecs_tasks WHEN json_extract(new.internal,'$.cleaned')=1 BEGIN SELECT RAISE(FAIL,'injected volume cleanup write failure'); END")
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED')
    failure(database, 'injected volume cleanup write failure')
    assert not volumes(owner)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_cleanup')
    start(emulator)
    def cleaned():
        with sqlite3.connect(database) as db: return db.execute("SELECT json_extract(internal,'$.cleaned') FROM ecs_tasks").fetchone()[0] == 1
    until(cleaned)
    assert not volumes(owner) and not docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).strip()


def test_docker_volume_driver_options_apply_to_native_storage(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    options = {'type': 'tmpfs', 'device': 'tmpfs', 'o': 'size=1048576'}
    arn, task = run(api, volumes=[{'name': 'data', 'dockerVolumeConfiguration': {'scope': 'task', 'driver': 'local', 'driverOpts': options}}], containerDefinitions=[container('app', mountPoints=[mount()])])
    name, = volumes(owner)
    assert json.loads(docker('volume', 'inspect', name))[0]['Options'] == options
    with pytest.raises(subprocess.CalledProcessError) as error:
        docker('exec', native(task), 'python3', '-c', "open('/data/too-large','wb').write(b'x'*2097152)")
    assert 'No space left on device' in error.value.output
    stop(api, arn, owner)


def test_pending_volume_data_survives_service_module_switching(runtime, emulator):
    import requests
    ecs_binary, s3_binary = os.environ.get('AWS_MOCK_ECS_ONLY_BINARY'), os.environ.get('AWS_MOCK_S3_BINARY')
    if not ecs_binary or not s3_binary: pytest.skip('Set ECS-only and S3-only binaries')
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, volumes=[{'name': 'data'}], containerDefinitions=[
        container('app', dependsOn=dependency('init', 'SUCCESS'), mountPoints=[mount(readonly=True)]),
        container('init', "import time,os;open('/data/value','w').write('retained');\nwhile not os.path.exists('/data/ready'):time.sleep(.1)", essential=False, mountPoints=[mount()]),
    ])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    def waiting():
        task = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        return task if task['containers'][1]['lastStatus'] == 'RUNNING' else None
    task = until(waiting); source = native(task, 'init')
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=s3_binary)
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'s3': 'running'}
    assert read(task, name='init') == 'retained'
    docker('exec', source, 'touch', '/data/ready')
    until(lambda: json.loads(docker('inspect', source))[0]['State']['Status'] == 'exited')
    assert len(volumes(owner)) == 1
    process.kill(); process.wait(timeout=15)
    emulator(executable=ecs_binary)
    task = wait(api, arn, 'RUNNING')
    assert native(task, 'init') == source and read(task) == 'retained'
    stop(api, arn, owner)


def test_managed_storage_rejects_execution_before_allocating_task_resources(runtime):
    _, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    for config in [
        {'configuredAtLaunch': True},
        {'efsVolumeConfiguration': {'fileSystemId': 'fs-12345678'}},
        {'s3filesVolumeConfiguration': {'fileSystemArn': 'arn:aws:s3files:us-east-1:000000000000:file-system/fs-12345678'}},
        {'fsxWindowsFileServerVolumeConfiguration': {'fileSystemId': 'fs-12345678', 'rootDirectory': '/', 'authorizationConfig': {'credentialsParameter': 'secret', 'domain': 'example.test'}}},
    ]:
        definition(api, volumes=[dict(name='data', **config)], containerDefinitions=[container('app', mountPoints=[mount()])])
        with pytest.raises(ClientError) as error: api.run_task(cluster='app', taskDefinition='app')
        assert error.value.response['Error']['Code'] == 'NotImplemented'
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone()[0] == 0
    assert not volumes(owner)


def test_cancel_partial_start_removes_task_storage(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, volumes=[{'name': 'data'}], containerDefinitions=[
        container('app', dependsOn=dependency('init', 'SUCCESS'), volumesFrom=[{'sourceContainer': 'init'}]),
        container('init', essential=False, mountPoints=[mount()]),
    ])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    def waiting():
        task = api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]
        return task if task['containers'][1]['lastStatus'] == 'RUNNING' else None
    task = until(waiting)
    assert task['lastStatus'] == 'PENDING' and 'runtimeId' not in task['containers'][0]
    assert len(volumes(owner)) == 1
    stop(api, arn, owner)

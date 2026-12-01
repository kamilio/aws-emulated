import base64
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, definition, start
from test_ecs_runtime import IMAGE, docker, empty, runtime, wait
from test_logs import client as logs_client
from test_logs_cli import cli

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires a reachable Docker daemon and Python 3.11 image')
GROUP = '/ecs/application'


def app(api, code='import time;print("ready",flush=True);time.sleep(120)', options=None, automatic=False, **kwargs):
    settings = {'awslogs-group': GROUP, 'awslogs-region': 'us-east-1', 'awslogs-stream-prefix': 'local'}
    if options is not None: settings.update(options)
    container = {'name': 'web', 'image': IMAGE, 'entryPoint': ['python3', '-u', '-c'], 'command': [code], 'memory': 64}
    if not automatic: container['logConfiguration'] = {'logDriver': 'awslogs', 'options': settings}
    return definition(api, containerDefinitions=[container], **kwargs)


def events(logs, group=GROUP):
    return [event for page in logs.get_paginator('filter_log_events').paginate(logGroupName=group) for event in page['events']]


def until(check, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value: return value
        time.sleep(.1)
    raise AssertionError('Condition did not become true')


def marker(logs, text):
    return until(lambda: any(text in event['message'] for event in events(logs)))


def failure(database, message):
    until(lambda: message in database.with_name('server.log').read_text())


@pytest.mark.parametrize("legacy_checkpoint", [False, True])
def test_output_split_unicode_cross_region_crash_and_final_flush(runtime, emulator, legacy_checkpoint):
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint, region='eu-west-1')
    logs.create_log_group(logGroupName=GROUP)
    code = '''import os,sys,time
print('stdout-ready',flush=True)
print('stderr-ready',file=sys.stderr,flush=True)
data=('界'*10000+'\\n').encode()
os.write(1,data[:20000])
while not os.path.exists('/continue'):time.sleep(.05)
os.write(1,data[20000:])
print('after-crash',flush=True)
os.write(2,b'final-unterminated')
'''
    app(api, code, {'awslogs-region': 'eu-west-1'})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
    marker(logs, 'stdout-ready'); marker(logs, 'stderr-ready')
    # A partial line is checkpointed before killing the emulator.
    def pending():
        with sqlite3.connect(database) as db:
            row = db.execute('SELECT cursors FROM ecs_log_sources').fetchone()
        return row and json.loads(row[0])['pending']['stdout']['bytes']
    until(pending)
    initial_ids = {v['eventId'] for v in events(logs)}
    process.kill(); process.wait(timeout=15)
    if legacy_checkpoint:
        with sqlite3.connect(database) as db:
            cursor = json.loads(db.execute('SELECT cursors FROM ecs_log_sources').fetchone()[0])
            for pending in cursor['pending'].values(): pending.pop('record_time', None)
            db.execute('UPDATE ecs_log_sources SET cursors=?', [json.dumps(cursor)])
    docker('exec', native, 'touch', '/continue')
    until(lambda: json.loads(docker('inspect', native))[0]['State']['Status'] == 'exited')
    start(emulator); wait(api, arn, 'STOPPED'); empty(owner)
    output = events(logs)
    assert initial_ids <= {v['eventId'] for v in output}
    assert len(output) == 5
    text = ''.join(v['message'] for v in output)
    assert text.count('界') == 10000 and '\ufffd' not in text
    for value in ['stdout-ready', 'stderr-ready', 'after-crash', 'final-unterminated']:
        assert text.count(value) == 1
    assert {v['logStreamName'] for v in output} == {'local/web/' + arn.rsplit('/', 1)[1]}
    assert logs_client(endpoint).describe_log_groups()['logGroups'] == []
    assert logs_client(endpoint, account='111111111111', region='eu-west-1').describe_log_groups()['logGroups'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_log_sources').fetchone()[0] == 0


@pytest.mark.parametrize(('text', 'legacy_checkpoint'), [
    pytest.param('界' * 10000, False, id='unicode'),
    pytest.param('a' * 16384, False, id='one-fragment'),
    pytest.param('b' * 32768, False, id='two-fragments'),
    pytest.param('界' * 10000, True, id='legacy-checkpoint'),
])
def test_long_final_line_delivered_while_container_remains_running(runtime, emulator, text, legacy_checkpoint):
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint)
    logs.create_log_group(logGroupName=GROUP)
    app(api, 'import time;print(' + repr(text) + ',flush=True);time.sleep(120)')
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    wait(api, arn, 'RUNNING')
    until(lambda: any(event['message'] == text for event in events(logs)))
    if legacy_checkpoint:
        process.kill(); process.wait(timeout=15)
        # Older builds saved the frames but left a final split line buffered.
        with sqlite3.connect(database) as db:
            cursor = json.loads(db.execute('SELECT cursors FROM ecs_log_sources').fetchone()[0])
            cursor['pending']['stdout']['bytes'] = base64.b64encode(text.encode()).decode()
            for pending in cursor['pending'].values(): pending.pop('record_time', None)
            db.execute('UPDATE ecs_log_sources SET cursors=?', [json.dumps(cursor)])
            db.execute('DELETE FROM logs_events')
        start(emulator)
        until(lambda: any(event['message'] == text for event in events(logs)))
    assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['lastStatus'] == 'RUNNING'
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED'); empty(owner)
    assert [event['message'] for event in events(logs)] == [text]


def test_creation_options_native_id_and_initialization_errors(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint)
    app(api)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'STOPPED'); empty(owner)
    assert task['stopCode'] == 'TaskFailedToStart'
    assert 'Cannot initialize awslogs' in task['stoppedReason']
    assert 'startedAt' not in task
    assert logs.describe_log_groups()['logGroups'] == []
    # EC2 launch permits no prefix, using the native container ID.
    definition(api, containerDefinitions=[{'name': 'web', 'image': IMAGE, 'memory': 64, 'entryPoint': ['python3', '-c'], 'command': ['print("native-stream");print();print("carriage\\r");print("last",end="")'], 'logConfiguration': {'logDriver': 'awslogs', 'options': {'awslogs-group': GROUP, 'awslogs-region': 'us-east-1', 'awslogs-create-group': 'true'}}}])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'STOPPED'); empty(owner)
    output = events(logs)
    assert [v['message'] for v in output] == ['native-stream', 'carriage\r', 'last']
    assert {v['logStreamName'] for v in output} == {task['containers'][0]['runtimeId']}
    app(api, options={'awslogs-create-stream': 'false'})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'STOPPED'); empty(owner)
    assert task['stopCode'] == 'TaskFailedToStart' and 'startedAt' not in task
    assert len(logs.describe_log_streams(logGroupName=GROUP)['logStreams']) == 1


@pytest.mark.parametrize('automatic', [False, True])
@pytest.mark.parametrize('table,operation', [('logs_events', 'INSERT'), ('ecs_log_sources', 'UPDATE')])
def test_delivery_transaction_failure_retains_native_output_and_recovers_once(runtime, emulator, table, operation, automatic):
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint)
    group = '/aws/ecs/app' if automatic else GROUP
    logs.create_log_group(logGroupName=group)
    with sqlite3.connect(database) as db:
        db.execute(f"CREATE TRIGGER fail_logs BEFORE {operation} ON {table} BEGIN SELECT RAISE(FAIL,'injected log delivery failure'); END")
    app(api, 'print("retained-output")', automatic=automatic)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    wait(api, arn, 'STOPPED'); failure(database, 'injected log delivery failure')
    native = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()
    assert len(native) == 1 and events(logs, group) == []
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_logs')
    start(emulator); empty(owner)
    output = events(logs, group)
    assert len(output) == 1 and output[0]['message'].strip() == 'retained-output'


def test_deleted_destination_retains_output_until_stream_restored(runtime):
    _, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); logs.create_log_group(logGroupName=GROUP)
    app(api, 'import os,time;print("before-deletion",flush=True)\nwhile not os.path.exists("/continue"):time.sleep(.05)\nprint("after-deletion",flush=True)')
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
    marker(logs, 'before-deletion')
    stream = events(logs)[0]['logStreamName']
    logs.delete_log_group(logGroupName=GROUP)
    docker('exec', native, 'touch', '/continue')
    wait(api, arn, 'STOPPED'); failure(database, 'ResourceNotFoundException')
    assert logs.describe_log_groups()['logGroups'] == []
    assert json.loads(docker('inspect', native))[0]['State']['Status'] == 'exited'
    logs.create_log_group(logGroupName=GROUP)
    logs.create_log_stream(logGroupName=GROUP, logStreamName=stream)
    empty(owner)
    assert [v['message'].strip() for v in events(logs)] == ['after-deletion']


def test_invalid_options_reject_run_without_tasks(runtime):
    _, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    for options in [{'awslogs-region': ''}, {'awslogs-create-group': 'yes'}, {'mode': 'blocking'}, {'awslogs-multiline-pattern': 'ERROR'}, {'awslogs-datetime-format': '%Y'}]:
        app(api, options=options)
        with pytest.raises(ClientError): api.run_task(cluster='app', taskDefinition='app')
        assert api.list_tasks(cluster='app')['taskArns'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM ecs_log_sources').fetchone()[0] == 0
    empty(owner)


@pytest.mark.parametrize('pending', [False, True])
def test_temporarily_omitting_logs_preserves_output_and_pending_tasks(runtime, emulator, pending):
    binary = os.environ.get('AWS_MOCK_ECS_NO_LOGS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ECS_NO_LOGS_BINARY to check module recovery')
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); logs.create_log_group(logGroupName=GROUP)
    if pending:
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_prepare BEFORE INSERT ON ecs_log_sources BEGIN SELECT RAISE(FAIL,'injected log prepare failure'); END")
    app(api, 'import os,time;print("started",flush=True)\nwhile not os.path.exists("/continue"):time.sleep(.05)\nprint("finished",flush=True)')
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    if pending:
        failure(database, 'injected log prepare failure')
    else:
        wait(api, arn, 'RUNNING'); marker(logs, 'started')
    process.kill(); process.wait(timeout=15)
    if pending:
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_prepare')
    process, _, _ = emulator(executable=binary)
    with pytest.raises(ClientError, match='logs module'):
        api.run_task(cluster='app', taskDefinition='app')
    if pending:
        failure(database, 'TaskLogDeliveryUnavailable')
        assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['lastStatus'] == 'PENDING'
        native = docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).strip()
        assert json.loads(docker('inspect', native))[0]['State']['Status'] == 'created'
    else:
        native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
        docker('exec', native, 'touch', '/continue')
        wait(api, arn, 'STOPPED'); failure(database, 'ECS log delivery requires the logs module')
        assert json.loads(docker('inspect', native))[0]['State']['Status'] == 'exited'
    process.kill(); process.wait(timeout=15); start(emulator)
    if pending:
        native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
        docker('exec', native, 'touch', '/continue')
    wait(api, arn, 'STOPPED'); empty(owner)
    assert [v['message'].strip() for v in events(logs)] == ['started', 'finished']


def test_omitting_logs_can_cancel_a_prepared_unstarted_container(runtime, emulator, tmp_path):
    import shutil
    import sys
    binary = os.environ.get('AWS_MOCK_ECS_NO_LOGS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ECS_NO_LOGS_BINARY to check module recovery')
    process, endpoint, database, owner = runtime
    process.kill(); process.wait(timeout=15)
    marker_path = tmp_path / 'starting'
    wrapper = tmp_path / 'docker-gated'
    executable = shutil.which('docker')
    wrapper.write_text(f'''#!{sys.executable}
import os,sys,time
from pathlib import Path
if sys.argv[1]=='start':
 parent = os.getppid()
 Path({str(marker_path)!r}).touch()
 while os.getppid() == parent: time.sleep(.05)
 raise SystemExit(0)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o700)
    process, _, _ = emulator('--docker', str(wrapper), executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); logs.create_log_group(logGroupName=GROUP)
    app(api)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    until(marker_path.exists)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_log_sources').fetchone()[0] == 1
    process.kill(); process.wait(timeout=15)
    emulator(executable=binary)
    api.stop_task(cluster='app', task=arn)
    wait(api, arn, 'STOPPED'); empty(owner)
    def cleared():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT count(*) FROM ecs_log_sources').fetchone()[0] == 0
    until(cleared)


def test_nonessential_exit_flushes_before_task_stops(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); logs.create_log_group(logGroupName=GROUP)
    value = app(api)['containerDefinitions'][0]
    sidecar = dict(value, name='sidecar', essential=False, command=['print("sidecar-final",end="")'])
    definition(api, containerDefinitions=[value, sidecar])
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING')
    try:
        marker(logs, 'sidecar-final')
    except AssertionError:
        native = next(container['runtimeId'] for container in task['containers'] if container['name'] == 'sidecar')
        print('Sidecar native state:', json.loads(docker('inspect', native))[0]['State'])
        print('Sidecar native output:', repr(docker('logs', native)))
        raise
    assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['lastStatus'] == 'RUNNING'
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED'); empty(owner)
    assert sorted(v['message'] for v in events(logs)) == ['ready', 'sidecar-final']


def test_fargate_requires_stream_prefix_before_allocating_resources(runtime):
    _, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    value = app(api)['containerDefinitions'][0]
    del value['logConfiguration']['options']['awslogs-stream-prefix']
    definition(api, networkMode='awsvpc', requiresCompatibilities=['FARGATE'], cpu='256', memory='512', containerDefinitions=[value])
    with pytest.raises(ClientError, match='awslogs-stream-prefix'):
        api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE', networkConfiguration={'awsvpcConfiguration': {'subnets': ['subnet-00000000000000000']}})
    assert api.list_tasks(cluster='app')['taskArns'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_log_sources').fetchone()[0] == 0
    empty(owner)


def test_existing_stream_with_creation_disabled(runtime, emulator, tmp_path):
    import shutil
    import sys
    process, endpoint, _, owner = runtime
    process.kill(); process.wait(timeout=15)
    marker_path, gate = tmp_path / 'creating', tmp_path / 'gate'
    gate.touch()
    wrapper = tmp_path / 'docker-gated'
    executable = shutil.which('docker')
    wrapper.write_text(f'''#!{sys.executable}
import os,sys,time
from pathlib import Path
if sys.argv[1:]==['system','dial-stdio']:
 Path({str(marker_path)!r}).touch()
 while Path({str(gate)!r}).exists(): time.sleep(.05)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o700)
    emulator('--docker', str(wrapper), executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); logs.create_log_group(logGroupName=GROUP)
    app(api, 'print("existing-stream")', {'awslogs-create-stream': 'false'})
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    until(marker_path.exists)
    stream = 'local/web/' + arn.rsplit('/', 1)[1]
    logs.create_log_stream(logGroupName=GROUP, logStreamName=stream)
    gate.unlink()
    task = wait(api, arn, 'STOPPED'); empty(owner)
    assert task['stopCode'] == 'EssentialContainerExited'
    assert [(v['logStreamName'], v['message']) for v in events(logs)] == [(stream, 'existing-stream')]


@pytest.mark.parametrize('region', ['us-east-1', 'eu-west-1'])
def test_default_capture_cli_crash_recreation_and_unchanged_definition(runtime, emulator, region):
    process, endpoint, database, owner = runtime
    api = client(endpoint, region=region); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint, region=region); group = '/aws/ecs/app'
    code = '''import os,sys,time
print('default-stdout',flush=True)
print('default-stderr',file=sys.stderr,flush=True)
while not os.path.exists('/continue'):time.sleep(.05)
print('after-deletion',flush=True)
sys.stderr.write('final-unterminated')
'''
    registered = app(api, code, automatic=True)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
    until(lambda: len(events(logs, group)) == 2)
    before = events(logs, group)
    assert {v['message'] for v in before} == {'default-stdout', 'default-stderr'}
    assert {v['logStreamName'] for v in before} == {'ecs/web/' + arn.rsplit('/', 1)[1]}
    assert json.loads(docker('inspect', native))[0]['HostConfig']['LogConfig']['Type'] == 'local'
    assert logs_client(endpoint, region=region, account='111111111111').describe_log_groups()['logGroups'] == []
    other = 'eu-west-1' if region == 'us-east-1' else 'us-east-1'
    assert logs_client(endpoint, region=other).describe_log_groups()['logGroups'] == []
    assert 'default-stderr' in cli(endpoint, '--region', region, 'logs', 'tail', group, '--since', '1h')
    process.kill(); process.wait(timeout=15); start(emulator)
    wait(api, arn, 'RUNNING')
    assert events(logs, group) == before
    assert api.describe_task_definition(taskDefinition='app')['taskDefinition'] == registered
    assert 'logConfiguration' not in registered['containerDefinitions'][0]
    logs.delete_log_group(logGroupName=group)
    docker('exec', native, 'touch', '/continue')
    wait(api, arn, 'STOPPED'); empty(owner)
    assert [v['message'] for v in events(logs, group)] == ['after-deletion', 'final-unterminated']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_log_sources').fetchone()[0] == 0


@pytest.mark.parametrize('adopt', [False, True])
def test_default_capture_module_removal_and_adoption(runtime, emulator, adopt):
    binary = os.environ.get('AWS_MOCK_ECS_NO_LOGS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ECS_NO_LOGS_BINARY to check module recovery')
    process, endpoint, database, owner = runtime
    if adopt:
        process.kill(); process.wait(timeout=15)
        process, _, _ = emulator(executable=binary)
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); group = '/aws/ecs/app'
    app(api, 'import os,time;print("started",flush=True)\nwhile not os.path.exists("/continue"):time.sleep(.05)\nprint("finished",flush=True)', automatic=True)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    native = wait(api, arn, 'RUNNING')['containers'][0]['runtimeId']
    if not adopt:
        until(lambda: len(events(logs, group)) == 1)
        before = events(logs, group)
        process.kill(); process.wait(timeout=15)
        process, _, _ = emulator(executable=binary)
        docker('exec', native, 'touch', '/continue')
        wait(api, arn, 'STOPPED'); failure(database, 'ECS log delivery requires the logs module')
        assert json.loads(docker('inspect', native))[0]['State']['Status'] == 'exited'
    process.kill(); process.wait(timeout=15); start(emulator)
    if adopt:
        wait(api, arn, 'RUNNING')
        until(lambda: logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'])
        until(lambda: len(events(logs, group)) == 1)
        docker('exec', native, 'touch', '/continue')
    wait(api, arn, 'STOPPED'); empty(owner)
    output = events(logs, group)
    assert [v['message'] for v in output] == ['started', 'finished']
    if not adopt: assert output[0] == before[0]

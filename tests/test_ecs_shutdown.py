import json
import os
import time

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, definition, start
from test_ecs_runtime import IMAGE, docker, empty, runtime, wait
from test_ecs_logs import events, until
from test_logs import client as logs_client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the Python 3.11 image')
GROUP = '/ecs/shutdown'


def app(api, timeout=None, delay=7):
    code = f'''import signal,sys,time
stopping=False
def stop(*args):
 global stopping
 if stopping:return
 stopping=True
 print('stopping',flush=True)
 time.sleep({delay})
 print('flushed',flush=True)
 sys.exit(0)
signal.signal(signal.SIGTERM,stop)
print('ready',flush=True)
while True:time.sleep(.1)
'''
    container = {'name': 'app', 'image': IMAGE, 'entryPoint': ['python3', '-u', '-c'], 'command': [code], 'memory': 64, 'logConfiguration': {'logDriver': 'awslogs', 'options': {'awslogs-group': GROUP, 'awslogs-region': 'us-east-1', 'awslogs-stream-prefix': 'shutdown'}}}
    if timeout is not None: container['stopTimeout'] = timeout
    return definition(api, containerDefinitions=[container])


def setup(endpoint, timeout=None, delay=7):
    api = client(endpoint); api.create_cluster(clusterName='app')
    logs = logs_client(endpoint); logs.create_log_group(logGroupName=GROUP)
    app(api, timeout, delay)
    arn = api.run_task(cluster='app', taskDefinition='app')['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING')
    until(lambda: any(v['message'].strip() == 'ready' for v in events(logs, GROUP)))
    return api, logs, arn, task['containers'][0]['runtimeId']


@pytest.mark.parametrize('timeout', [None, 0, 2, 125], ids=['default', 'zero-default', 'short', 'long'])
def test_stop_timeout_preserves_flush_or_enforces_configured_limit(runtime, timeout):
    _, endpoint, database, owner = runtime
    delay = 122 if timeout == 125 else 7
    api, logs, arn, _ = setup(endpoint, timeout, delay)
    before = time.monotonic(); api.stop_task(cluster='app', task=arn)
    task = until(lambda: value if (value := api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0])['lastStatus'] == 'STOPPED' else None, timeout=delay + 25)
    empty(owner)
    output = [v['message'].strip() for v in events(logs, GROUP)]
    if timeout == 2:
        assert task['containers'][0]['exitCode'] == 137 and output == ['ready', 'stopping']
    else:
        assert task['containers'][0]['exitCode'] == 0 and output == ['ready', 'stopping', 'flushed']
        assert time.monotonic() - before >= delay
    assert task['stopCode'] == 'UserInitiated'
    assert 'Docker operation timed out' not in database.with_name('server.log').read_text()


def test_native_stop_continues_across_emulator_crash(runtime, emulator):
    process, endpoint, _, owner = runtime
    api, logs, arn, native = setup(endpoint, timeout=20, delay=7)
    api.stop_task(cluster='app', task=arn)
    until(lambda: 'stopping' in docker('logs', native))
    process.kill(); process.wait(timeout=15)
    until(lambda: not json.loads(docker('inspect', native))[0]['State']['Running'])
    assert 'flushed' in docker('logs', native)
    start(emulator)
    task = wait(api, arn, 'STOPPED'); empty(owner)
    assert task['containers'][0]['exitCode'] == 0
    assert [v['message'].strip() for v in events(logs, GROUP)] == ['ready', 'stopping', 'flushed']


def test_shutdown_timeouts_validate_without_allocating_definition_revisions(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint)
    for value in [-1, 2147483648]:
        with pytest.raises(ClientError): app(api, timeout=value)
    for value in [0, 1, 121]:
        with pytest.raises(ClientError):
            definition(api, networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[{'name': 'app', 'image': IMAGE, 'stopTimeout': value}])
    assert app(api, timeout=0)['revision'] == 1
    empty(owner)


def test_shutdown_grace_does_not_block_other_tasks_or_independent_containers(runtime):
    from test_ecs_dependencies import container
    _,endpoint,_,owner=runtime
    api=client(endpoint);api.create_cluster(clusterName='app')
    code='''import os,signal,sys,time
def stop(*args):
 print('stopping',flush=True)
 while not os.path.exists('/finish'):time.sleep(.05)
 print('flushed',flush=True);sys.exit(0)
signal.signal(signal.SIGTERM,stop)
print('ready',flush=True)
while True:time.sleep(.1)
'''
    definition(api,containerDefinitions=[container('first',code,stopTimeout=60),container('second',code,stopTimeout=60)])
    arn=api.run_task(cluster='app',taskDefinition='app')['tasks'][0]['taskArn']
    task=wait(api,arn,'RUNNING');native=[v['runtimeId'] for v in task['containers']]
    until(lambda:all('ready' in docker('logs',v) for v in native))
    api.stop_task(cluster='app',task=arn)
    try:
        # Both independent containers receive SIGTERM before either exits.
        until(lambda:all('stopping' in docker('logs',v) for v in native),timeout=10)
        value=api.describe_tasks(cluster='app',tasks=[arn])['tasks'][0]
        assert value['lastStatus']=='STOPPING' and 'stoppedAt' not in value
        definition(api,containerDefinitions=[container('other')])
        other=api.run_task(cluster='app',taskDefinition='app')['tasks'][0]['taskArn']
        until(lambda:api.describe_tasks(cluster='app',tasks=[other])['tasks'][0]['lastStatus']=='RUNNING',timeout=10)
        api.stop_task(cluster='app',task=other)
        until(lambda:api.describe_tasks(cluster='app',tasks=[other])['tasks'][0]['lastStatus']=='STOPPED',timeout=10)
        assert all(json.loads(docker('inspect',v))[0]['State']['Running'] for v in native)
    finally:
        for value in native:docker('exec',value,'touch','/finish')
    task=wait(api,arn,'STOPPED');empty(owner)
    assert all(v['exitCode']==0 for v in task['containers'])


def test_failed_native_stop_retries_without_repeating_a_pending_request(runtime,emulator,tmp_path):
    import shutil
    import sys
    from test_ecs_logs import failure
    process,endpoint,database,owner=runtime
    process.terminate();process.wait(timeout=15)
    attempts=tmp_path/'stop-attempts'
    wrapper=tmp_path/'docker-fail-stop-once'
    executable=shutil.which('docker')
    wrapper.write_text(f'''#!{sys.executable}
import os,sys
from pathlib import Path
if sys.argv[1]=='stop':
 path=Path({str(attempts)!r})
 first=not path.exists()
 with path.open('a') as output:output.write(sys.argv[-1]+'\\n')
 if first:
  print('injected native stop failure',file=sys.stderr);sys.exit(1)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o700);emulator('--docker',str(wrapper))
    api,logs,arn,native=setup(endpoint,timeout=20,delay=5)
    api.stop_task(cluster='app',task=arn)
    failure(database,'injected native stop failure')
    task=wait(api,arn,'STOPPED');empty(owner)
    assert task['containers'][0]['exitCode']==0
    assert attempts.read_text().splitlines()==[native,native]
    assert [v['message'].strip() for v in events(logs,GROUP)]==['ready','stopping','flushed']

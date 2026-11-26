import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_lambda_runtime import client as functions, create, invoke
from test_stepfunctions import client, machine, start, finished, history, wait_for_history
from test_stepfunctions_callbacks import receive
from test_sns import client as service, queue, messages

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires Docker and official Lambda runtime')

SOURCE = '''import boto3,json,time
def handler(event,context):
 if 'token' not in event: return {'warm':True}
 sqs=boto3.client('sqs')
 url=sqs.get_queue_url(QueueName='lambda-callbacks')['QueueUrl']
 sqs.send_message(QueueUrl=url,MessageBody=json.dumps({'token':event['token']}))
 if event.get('self_reply'):
  boto3.client('stepfunctions').send_task_success(taskToken=event['token'],output='{"worker":true}')
 time.sleep(event.get('delay',0))
 if event.get('fail'): raise ValueError('invocation failed')
 return {'ignored':True}
'''


def setup(endpoint, name):
    api, fn, sqs = client(endpoint), functions(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'lambda-callbacks')
    function = create(fn, name, SOURCE)['FunctionArn']
    fn.update_function_configuration(FunctionName=function, Timeout=20)
    invoke(fn, function)
    return api, fn, sqs, url, function


def task(function, **options):
    return dict(Type='Task', Resource='arn:aws:states:::lambda:invoke.waitForTaskToken',
        Parameters={'FunctionName': function, 'Payload': {'token.$': '$$.Task.Token', 'delay.$': '$.delay',
            'self_reply.$': '$.self_reply', 'fail.$': '$.fail'}}, End=True, **options)


def test_lambda_callback_heartbeat_begins_after_invocation_returns(emulator, name):
    _, endpoint, _ = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    arn = machine(api, {'Work': task(function, HeartbeatSeconds=1, TimeoutSeconds=10)})['stateMachineArn']
    execution = start(api, arn, {'delay': 2, 'self_reply': False, 'fail': False})
    token = receive(sqs, url)[0]['token']
    time.sleep(1.2)
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    api.send_task_heartbeat(taskToken=token)  # Accepted while the heartbeat clock is suspended.
    wait_for_history(api, execution, 'TaskSubmitted')
    api.send_task_heartbeat(taskToken=token)
    api.send_task_success(taskToken=token, output='{"external":42}')
    assert json.loads(finished(api, execution)['output']) == {'external': 42}
    fn.delete_function(FunctionName=function)


@pytest.mark.parametrize('fail', [False, True])
def test_lambda_callback_early_reply_waits_for_invocation_and_function_error_wins(emulator, name, fail):
    _, endpoint, _ = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    arn = machine(api, {'Work': task(function, HeartbeatSeconds=1, TimeoutSeconds=10)})['stateMachineArn']
    execution = start(api, arn, {'delay': 2, 'self_reply': True, 'fail': fail})
    token = receive(sqs, url)[0]['token']
    time.sleep(.3)
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=token, output='false')
    result = finished(api, execution, 'FAILED' if fail else 'SUCCEEDED')
    if fail: assert result['error'] == 'ValueError' and 'invocation failed' in result['cause']
    else: assert json.loads(result['output']) == {'worker': True}
    fn.delete_function(FunctionName=function)


def test_lambda_callback_early_reply_does_not_bypass_task_timeout(emulator, name):
    _, endpoint, database = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    arn = machine(api, {'Work': task(function, TimeoutSeconds=1)})['stateMachineArn']
    execution = start(api, arn, {'delay': 2, 'self_reply': True, 'fail': False})
    token = receive(sqs, url)[0]['token']
    assert finished(api, execution, 'FAILED', timeout=4)['error'] == 'States.Timeout'
    time.sleep(2)
    assert api.describe_execution(executionArn=execution)['status'] == 'FAILED'
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_heartbeat(taskToken=token)
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    fn.delete_function(FunctionName=function)


def test_lambda_async_callback_starts_heartbeat_at_handoff(emulator, name):
    _, endpoint, _ = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    state = task(function, HeartbeatSeconds=1, TimeoutSeconds=10)
    state['Parameters']['InvocationType'] = 'Event'
    arn = machine(api, {'Work': state})['stateMachineArn']
    execution = start(api, arn, {'delay': 2, 'self_reply': False, 'fail': False})
    token = receive(sqs, url)[0]['token']
    assert finished(api, execution, 'FAILED', timeout=4)['error'] == 'States.HeartbeatTimeout'
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=token, output='true')
    fn.delete_function(FunctionName=function)


def test_lambda_callback_submission_survives_module_removal_without_reinvocation(emulator, name):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, database = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    arn = machine(api, {'Work': task(function, HeartbeatSeconds=20, TimeoutSeconds=60)})['stateMachineArn']
    execution = start(api, arn, {'delay': 0, 'self_reply': False, 'fail': False})
    token = receive(sqs, url)[0]['token']
    wait_for_history(api, execution, 'TaskSubmitted')
    process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
    api.send_task_heartbeat(taskToken=token)
    api.send_task_success(taskToken=token, output='["after restart"]')
    assert json.loads(finished(api, execution)['output']) == ['after restart']
    process.kill(); process.wait(timeout=15); emulator()
    assert messages(sqs, url, wait=1) == []
    assert [e['type'] for e in history(api, execution)].count('TaskStarted') == 1
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    fn.delete_function(FunctionName=function)


def test_lambda_callback_submission_write_retries_without_invoking_again(emulator, name):
    _, endpoint, database = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    arn = machine(api, {'Work': task(function, HeartbeatSeconds=2, TimeoutSeconds=30)})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_lambda_submission BEFORE UPDATE OF submitted ON stepfunctions_callbacks WHEN OLD.submitted IS NULL BEGIN SELECT RAISE(ABORT,'lambda submission rejected'); END")
    execution = start(api, arn, {'delay': 0, 'self_reply': False, 'fail': False})
    token = receive(sqs, url)[0]['token']
    log = database.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'lambda submission rejected' not in log.read_text(): time.sleep(.05)
    assert 'lambda submission rejected' in log.read_text()
    api.send_task_success(taskToken=token, output='"durable reply"')
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_lambda_submission')
    assert json.loads(finished(api, execution)['output']) == 'durable reply'
    assert messages(sqs, url, wait=1) == []
    fn.delete_function(FunctionName=function)


def test_lambda_callback_heartbeats_during_delayed_submission_are_preserved(emulator, name):
    _, endpoint, database = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    arn = machine(api, {'Work': task(function, HeartbeatSeconds=2, TimeoutSeconds=30)})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_lambda_submission BEFORE UPDATE OF submitted ON stepfunctions_callbacks WHEN OLD.submitted IS NULL BEGIN SELECT RAISE(ABORT,'lambda submission rejected'); END")
    execution = start(api, arn, {'delay': 0, 'self_reply': False, 'fail': False})
    token = receive(sqs, url)[0]['token']
    log = database.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'lambda submission rejected' not in log.read_text(): time.sleep(.05)
    assert 'lambda submission rejected' in log.read_text()
    for _ in range(6):
        time.sleep(.4)
        api.send_task_heartbeat(taskToken=token)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_lambda_submission')
    wait_for_history(api, execution, 'TaskSubmitted')
    api.send_task_success(taskToken=token, output='"heartbeats preserved"')
    assert json.loads(finished(api, execution)['output']) == 'heartbeats preserved'
    assert messages(sqs, url, wait=1) == []
    fn.delete_function(FunctionName=function)


def test_lambda_callback_history_limit_closes_pending_submission(emulator, name):
    _, endpoint, database = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    arn = machine(api, {'Work': task(function)})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_lambda_submission BEFORE UPDATE OF submitted ON stepfunctions_callbacks WHEN OLD.submitted IS NULL BEGIN SELECT RAISE(ABORT,'lambda submission rejected'); END")
    execution = start(api, arn, {'delay': 0, 'self_reply': False, 'fail': False})
    token = receive(sqs, url)[0]['token']
    log = database.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'lambda submission rejected' not in log.read_text(): time.sleep(.05)
    assert 'lambda submission rejected' in log.read_text()
    with sqlite3.connect(database) as db:
        last = db.execute('SELECT MAX(id) FROM stepfunctions_history WHERE execution=?', (execution,)).fetchone()[0]
        db.executemany('INSERT INTO stepfunctions_history(execution,id,document) VALUES(?,?,?)', [
            (execution, i, json.dumps({'id': i, 'previousEventId': i-1, 'type': 'PassStateExited', 'timestamp': 1})) for i in range(last+1, 25000)])
        db.execute('DROP TRIGGER reject_lambda_submission')
    assert finished(api, execution, 'FAILED')['error'] == 'States.HistoryLimitExceeded'
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=token, output='true')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
        assert db.execute('SELECT COUNT(*) FROM stepfunctions_history').fetchone()[0] == 25000
    assert messages(sqs, url, wait=1) == []
    fn.delete_function(FunctionName=function)


def test_lambda_callback_early_saved_reply_and_pinned_version_survive_interrupted_invocation(emulator, name):
    from test_lambda_runtime import deployment
    process, endpoint, database = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    first = fn.publish_version(FunctionName=function)['Version']
    alias = fn.create_alias(FunctionName=function, Name='live', FunctionVersion=first)['AliasArn']
    arn = machine(api, {'Work': task(alias, HeartbeatSeconds=2, TimeoutSeconds=30)})['stateMachineArn']
    execution = start(api, arn, {'delay': 3, 'self_reply': False, 'fail': False})
    token = receive(sqs, url)[0]['token']
    api.send_task_success(taskToken=token, output='"saved before invocation ended"')
    updated = fn.update_function_code(FunctionName=function, ZipFile=deployment('def handler(event,context):\n raise ValueError("wrong version")\n'), Publish=True)['Version']
    fn.update_alias(FunctionName=function, Name='live', FunctionVersion=updated)
    process.kill(); process.wait(timeout=15); emulator()
    repeated = receive(sqs, url)[0]['token']
    assert repeated == token
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=token, output='false')
    assert json.loads(finished(api, execution, timeout=15)['output']) == 'saved before invocation ended'
    submitted = next(e for e in history(api, execution) if e['type'] == 'TaskSubmitted')
    assert json.loads(submitted['taskSubmittedEventDetails']['output'])['ExecutedVersion'] == first
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    fn.delete_function(FunctionName=function)


@pytest.mark.parametrize('parallel', [False, True])
def test_lambda_callback_submission_reschedules_heartbeat_inside_branches(emulator, name, parallel):
    from test_stepfunctions_branches import workflow
    _, endpoint, _ = emulator()
    api, fn, sqs, url, function = setup(endpoint, name)
    mapping = workflow({'Each': {'Type': 'Map', 'ItemProcessor': workflow({'Invoke': task(function, HeartbeatSeconds=1, TimeoutSeconds=10)}), 'End': True}})
    definition = workflow({'Together': {'Type': 'Parallel', 'Branches': [mapping, workflow({'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}})], 'End': True}}) if parallel else mapping
    arn = machine(api, definition['States'])['stateMachineArn']
    execution = start(api, arn, [{'delay': 0, 'self_reply': False, 'fail': False}])
    token = receive(sqs, url)[0]['token']
    wait_for_history(api, execution, 'TaskSubmitted')
    assert finished(api, execution, 'FAILED', timeout=4)['error'] == 'States.HeartbeatTimeout'
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=token, output='true')
    fn.delete_function(FunctionName=function)

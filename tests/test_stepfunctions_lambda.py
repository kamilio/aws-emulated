import base64
import json
import os
import sqlite3
import time

import pytest
from test_lambda_runtime import client as functions, create, deployment, invoke
from test_stepfunctions import client, machine, start, finished, history, wait_for_history
from test_sns import client as service, queue, messages

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')


def workflow(api, function, name='workflow', direct=False, **state):
    task = {'Type': 'Task', 'Resource': function if direct else 'arn:aws:states:::lambda:invoke', 'End': True}
    if not direct: task['Parameters'] = {'FunctionName': function, 'Payload.$': '$'}
    task.update(state)
    return machine(api, {'Invoke': task}, name=name)['stateMachineArn']


def test_real_lambda_direct_optimized_sdk_alias_and_context(emulator, name):
    _, endpoint, _ = emulator(); api, fn = client(endpoint), functions(endpoint)
    created = create(fn, name, Publish=True)
    alias = fn.create_alias(FunctionName=name, Name='live', FunctionVersion='1')['AliasArn']
    arn = workflow(api, alias, Parameters={'FunctionName': alias, 'Payload.$': '$', 'LogType': 'Tail', 'ClientContext': base64.b64encode(json.dumps({'custom': {'caller': 'workflow'}}).encode()).decode()})
    execution = start(api, arn, {'message': 'hello'})
    result = json.loads(finished(api, execution, timeout=30)['output'])
    assert result['StatusCode'] == 200 and result['ExecutedVersion'] == '1'
    assert result['Payload']['event'] == {'message': 'hello'}
    assert result['Payload']['arn'] == alias and result['Payload']['custom'] == {'caller': 'workflow'}
    assert result['SdkResponseMetadata']['RequestId'] == result['Payload']['request_id']
    assert b'function-log-' in base64.b64decode(result['LogResult'])
    direct = workflow(api, created['FunctionArn'], name='direct', direct=True)
    execution = start(api, direct, {'error_shaped': True})
    result = json.loads(finished(api, execution, timeout=30)['output'])
    assert result == {'errorType': 'user-data', 'errorMessage': 'success'}
    types = [e['type'] for e in history(api, execution)]
    assert types == ['ExecutionStarted', 'TaskStateEntered', 'LambdaFunctionScheduled', 'LambdaFunctionStarted', 'LambdaFunctionSucceeded', 'TaskStateExited', 'ExecutionSucceeded']
    sdk = workflow(api, alias, name='sdk', Resource='arn:aws:states:::aws-sdk:lambda:invoke')
    result = json.loads(finished(api, start(api, sdk, {'message': 'sdk'}), timeout=30)['output'])
    assert result['Payload']['event'] == {'message': 'sdk'}
    fn.delete_function(FunctionName=name)


def test_function_error_retry_and_catch(emulator, name):
    _, endpoint, _ = emulator(); api, fn = client(endpoint), functions(endpoint)
    function = create(fn, name, 'counter=0\ndef handler(event,context):\n global counter\n counter+=1\n if counter==1: raise ValueError("retry me")\n return {"attempt":counter,"retry":event["retry"]}\n')['FunctionArn']
    arn = workflow(api, function, Parameters={'FunctionName': function, 'Payload': {'retry.$': '$$.State.RetryCount'}}, Retry=[{'ErrorEquals': ['ValueError'], 'IntervalSeconds': 1, 'MaxAttempts': 1}])
    execution = start(api, arn)
    result = json.loads(finished(api, execution, timeout=30)['output'])
    assert result['Payload'] == {'attempt': 2, 'retry': 1}
    assert [e['type'] for e in history(api, execution)].count('TaskFailed') == 1
    missing = 'arn:aws:lambda:us-east-1:000000000000:function:does-not-exist'
    arn = machine(api, {
        'Invoke': {'Type': 'Task', 'Resource': 'arn:aws:states:::lambda:invoke', 'Parameters': {'FunctionName': missing}, 'Catch': [{'ErrorEquals': ['Lambda.ResourceNotFoundException'], 'ResultPath': '$.error', 'Next': 'Caught'}], 'End': True},
        'Caught': {'Type': 'Pass', 'End': True},
    }, name='catch')['stateMachineArn']
    result = json.loads(finished(api, start(api, arn, {'original': True}), timeout=10)['output'])
    assert result['original'] and result['error']['Error'] == 'Lambda.ResourceNotFoundException'
    fn.delete_function(FunctionName=name)


@pytest.mark.parametrize('modular', [False, True])
def test_persisted_response_survives_checkpoint_failure_and_restart(emulator, name, modular):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if modular and not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, state_file = emulator(); api, fn, sqs = client(endpoint), functions(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'invocation-count')
    source = '''import boto3
def handler(event,context):
 sqs=boto3.client('sqs')
 url=sqs.get_queue_url(QueueName='invocation-count')['QueueUrl']
 sqs.send_message(QueueUrl=url,MessageBody=context.aws_request_id)
 return {'answered':True}
'''
    function = create(fn, name, source)['FunctionArn']
    fn.update_function_configuration(FunctionName=name, Timeout=15)
    arn = workflow(api, function)
    with sqlite3.connect(state_file) as db: db.execute("CREATE TRIGGER fail_workflow_advance BEFORE UPDATE ON stepfunctions_executions WHEN json_extract(NEW.document,'$.status')='SUCCEEDED' BEGIN SELECT RAISE(ABORT,'injected completed workflow checkpoint failure'); END")
    execution = start(api, arn)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        with sqlite3.connect(state_file) as db: result = db.execute('SELECT outcome FROM stepfunctions_tasks WHERE execution=?', (execution,)).fetchone()
        if result and result[0]: break
        time.sleep(.1)
    assert result and result[0]
    assert json.loads(result[0])['result']['Payload'] == {'answered': True}
    received = messages(sqs, url, wait=5); assert len(received) == 1
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state_file) as db: db.execute('DROP TRIGGER fail_workflow_advance')
    process, _, _ = emulator(executable=binary if modular else None)
    result = json.loads(finished(api, execution, timeout=15)['output'])
    assert result['Payload'] == {'answered': True}
    if modular:
        process.kill(); process.wait(timeout=10); emulator()
    assert messages(sqs, url, wait=1) == []
    fn.delete_function(FunctionName=name)


def test_task_timeout_and_stop_ignore_late_function_results(emulator, name):
    _, endpoint, state_file = emulator(); api, fn = client(endpoint), functions(endpoint)
    function = create(fn, name, 'import time\ndef handler(event,context):\n time.sleep(event.get("sleep",0))\n return {"late":True}\n')['FunctionArn']
    fn.update_function_configuration(FunctionName=name, Timeout=10)
    invoke(fn, name)  # Warm the runtime so the test exercises time spent inside the function.
    arn = workflow(api, function, TimeoutSecondsPath='$.timeout')
    execution = start(api, arn, {'sleep': 2, 'timeout': 1})
    result = finished(api, execution, 'FAILED', timeout=5)
    assert result['error'] == 'States.Timeout'
    assert any(e['type'] == 'TaskTimedOut' for e in history(api, execution))
    time.sleep(2)
    assert api.describe_execution(executionArn=execution)['status'] == 'FAILED'
    stopped_arn = workflow(api, function, name='stop')
    stopped = start(api, stopped_arn, {'sleep': 2})
    wait_for_history(api, stopped, 'TaskStarted')
    api.stop_execution(executionArn=stopped, error='Cancelled', cause='test')
    time.sleep(3)
    assert api.describe_execution(executionArn=stopped)['status'] == 'ABORTED'
    assert not any(e['type'] == 'TaskSucceeded' for e in history(api, stopped))
    with sqlite3.connect(state_file) as db: assert db.execute('SELECT count(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    fn.delete_function(FunctionName=name)


def test_asynchronous_lambda_task_handoff_retains_lambda_destinations(emulator, name):
    _, endpoint, _ = emulator(); api, fn, sqs = client(endpoint), functions(endpoint), service(endpoint, 'sqs')
    function = create(fn, name, 'def handler(event,context):\n return {"received":event}\n')['FunctionArn']
    url, qarn = queue(sqs, 'async-workflow-output')
    fn.put_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=0, DestinationConfig={'OnSuccess': {'Destination': qarn}})
    arn = workflow(api, function, Parameters={'FunctionName': function, 'InvocationType': 'Event', 'Payload.$': '$'})
    result = json.loads(finished(api, start(api, arn, {'async': True}), timeout=10)['output'])
    assert result['StatusCode'] == 202 and 'Payload' not in result
    record = json.loads(messages(sqs, url, wait=15)[0]['Body'])
    assert record['responsePayload'] == {'received': {'async': True}}
    fn.delete_function(FunctionName=name)


def test_timed_out_attempt_cannot_overwrite_successful_retry(emulator, name):
    _, endpoint, _ = emulator(); api, fn = client(endpoint), functions(endpoint)
    source = 'import time\ncalls=0\ndef handler(event,context):\n global calls\n if event.get("warm"): return {}\n calls+=1\n if calls==1: time.sleep(4.5)\n return {"call":calls,"retry":event["retry"]}\n'
    function = create(fn, name, source)['FunctionArn']
    fn.update_function_configuration(FunctionName=name, Timeout=10)
    invoke(fn, name, {'warm': True})
    arn = workflow(api, function, Parameters={'FunctionName': function, 'Payload': {'retry.$': '$$.State.RetryCount'}}, TimeoutSeconds=3, Retry=[{'ErrorEquals': ['States.Timeout'], 'IntervalSeconds': 1, 'MaxAttempts': 1}])
    execution = start(api, arn)
    result = json.loads(finished(api, execution, timeout=10)['output'])
    assert result['Payload'] == {'call': 2, 'retry': 1}
    events = history(api, execution)
    assert len([e for e in events if e['type'] == 'TaskTimedOut']) == 1
    assert len([e for e in events if e['type'] == 'TaskSucceeded']) == 1
    fn.delete_function(FunctionName=name)


def test_lambda_tasks_preserve_json_payload_types(emulator, name):
    _, endpoint, _ = emulator(); api, fn = client(endpoint), functions(endpoint)
    function = create(fn, name, 'def handler(event,context):\n return {"value":event}\n')['FunctionArn']
    for integration, resource in [('optimized', 'arn:aws:states:::lambda:invoke'), ('sdk', 'arn:aws:states:::aws-sdk:lambda:invoke'), ('direct', function)]:
        arn = workflow(api, function, name=integration, direct=integration == 'direct', Resource=resource)
        for payload in ['plain text', '{"looks":"encoded"}', 42, False, None, ['array']]:
            execution = api.start_execution(stateMachineArn=arn, input=json.dumps(payload))['executionArn']
            if integration != 'direct' and isinstance(payload, (int, bool)):
                assert finished(api, execution, 'FAILED')['error'] == 'States.Runtime'
            else:
                result = json.loads(finished(api, execution, timeout=30)['output'])
                assert (result if integration == 'direct' else result['Payload']) == {'value': payload}
    fn.delete_function(FunctionName=name)


def test_response_write_failure_does_not_reinvoke_function(emulator, name):
    _, endpoint, database = emulator(); api, fn = client(endpoint), functions(endpoint)
    function = create(fn, name, 'calls=0\ndef handler(event,context):\n global calls\n calls+=1\n return {"calls":calls}\n')['FunctionArn']
    arn = workflow(api, function)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_response BEFORE UPDATE OF outcome ON stepfunctions_tasks BEGIN SELECT RAISE(ABORT,'injected response write failure'); END")
    execution = start(api, arn)
    log = database.parent / 'server.log'
    deadline = time.monotonic() + 30
    while 'Workflow task response persistence will retry' not in log.read_text():
        assert time.monotonic() < deadline, log.read_text()
        time.sleep(.1)
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_response')
    assert json.loads(finished(api, execution, timeout=10)['output'])['Payload'] == {'calls': 1}
    assert invoke(fn, name)[1] == {'calls': 2}
    fn.delete_function(FunctionName=name)


def test_inflight_task_keeps_published_version_after_alias_update_and_crash(emulator, name):
    process, endpoint, database = emulator(); api, fn = client(endpoint), functions(endpoint)
    create(fn, name, 'import time\ndef handler(event,context):\n time.sleep(5)\n return {"version":context.function_version,"arn":context.invoked_function_arn}\n')
    fn.update_function_configuration(FunctionName=name, Timeout=15)
    fn.publish_version(FunctionName=name)
    alias = fn.create_alias(FunctionName=name, Name='live', FunctionVersion='1')['AliasArn']
    arn = workflow(api, alias)
    execution = start(api, arn)
    deadline = time.monotonic() + 15
    while True:
        with sqlite3.connect(database) as db:
            task = db.execute('SELECT version,outcome FROM stepfunctions_tasks WHERE execution=?', (execution,)).fetchone()
        if task and task[0]: break
        assert time.monotonic() < deadline
        time.sleep(.02)
    assert task == ('1', None)
    fn.update_function_code(FunctionName=name, ZipFile=deployment('def handler(event,context):\n return {"wrong_version":True}\n'), Publish=True)
    fn.update_alias(FunctionName=name, Name='live', FunctionVersion='2')
    process.kill(); process.wait(timeout=10); emulator()
    result = json.loads(finished(api, execution, timeout=30)['output'])
    assert result['ExecutedVersion'] == '1' and result['Payload'] == {'version': '1', 'arn': alias}
    fn.delete_function(FunctionName=name)


@pytest.mark.parametrize('asynchronous', [False, True])
def test_database_failure_before_invocation_preserves_pending_task(emulator, name, asynchronous):
    _, endpoint, database = emulator(); api, fn, sqs = client(endpoint), functions(endpoint), service(endpoint, 'sqs')
    function = create(fn, name, 'calls=0\ndef handler(event,context):\n global calls\n calls+=1\n return {"calls":calls}\n')['FunctionArn']
    url, destination = queue(sqs, 'prepared-result')
    fn.put_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=0, DestinationConfig={'OnSuccess': {'Destination': destination}})
    arn = workflow(api, function, Parameters={'FunctionName': function, 'InvocationType': 'Event' if asynchronous else 'RequestResponse'})
    operation = 'INSERT ON lambda_events' if asynchronous else 'UPDATE OF version ON stepfunctions_tasks'
    with sqlite3.connect(database) as db:
        db.execute(f"CREATE TRIGGER fail_prepare BEFORE {operation} BEGIN SELECT RAISE(ABORT,'injected task preparation failure'); END")
    execution = start(api, arn)
    log = database.parent / 'server.log'
    deadline = time.monotonic() + 10
    while 'injected task preparation failure' not in log.read_text():
        assert time.monotonic() < deadline, log.read_text()
        time.sleep(.05)
    time.sleep(.3)  # Allow the workflow worker to observe a failed preparation.
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT version,outcome FROM stepfunctions_tasks WHERE execution=?', (execution,)).fetchone() == (None, None)
        assert db.execute('SELECT count(*) FROM lambda_events').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_prepare')
    result = json.loads(finished(api, execution, timeout=30)['output'])
    if asynchronous:
        assert result['StatusCode'] == 202
        assert json.loads(messages(sqs, url, wait=15)[0]['Body'])['responsePayload'] == {'calls': 1}
    else:
        assert result['Payload'] == {'calls': 1}
    assert invoke(fn, name)[1] == {'calls': 2}
    fn.delete_function(FunctionName=name)


@pytest.mark.parametrize('termination', ['timeout', 'stop'])
def test_preparation_retry_respects_timeout_and_stop(emulator, name, termination):
    _, endpoint, database = emulator(); api, fn = client(endpoint), functions(endpoint)
    function = create(fn, name, 'calls=0\ndef handler(event,context):\n global calls\n calls+=1\n return {"calls":calls}\n')['FunctionArn']
    arn = workflow(api, function, TimeoutSeconds=1 if termination == 'timeout' else 30)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_prepare BEFORE UPDATE OF version ON stepfunctions_tasks BEGIN SELECT RAISE(ABORT,'injected task preparation failure'); END")
    execution = start(api, arn)
    deadline = time.monotonic() + 10
    while 'Workflow task preparation will retry' not in (database.parent / 'server.log').read_text():
        assert time.monotonic() < deadline
        time.sleep(.05)
    if termination == 'timeout':
        assert finished(api, execution, 'FAILED')['error'] == 'States.Timeout'
    else:
        api.stop_execution(executionArn=execution)
        finished(api, execution, 'ABORTED')
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_prepare')
        assert db.execute('SELECT count(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    time.sleep(1.2)
    assert invoke(fn, name)[1] == {'calls': 1}
    fn.delete_function(FunctionName=name)

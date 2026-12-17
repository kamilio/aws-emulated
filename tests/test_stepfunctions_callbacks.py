import concurrent.futures
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client, machine, start, finished, history, wait_for_history, ROLE
from test_stepfunctions_branches import workflow
from test_sns import client as service, queue, messages


def callback(url, **options):
    return dict(Type='Task', Resource='arn:aws:states:::sqs:sendMessage.waitForTaskToken',
        Parameters={'QueueUrl': url, 'MessageBody': {'token.$': '$$.Task.Token', 'value.$': '$'}}, End=True, **options)


def receive(sqs, url, count=1):
    received = messages(sqs, url, count=count, wait=5)
    assert len(received) == count, received
    return [json.loads(item['Body']) for item in received]


def test_callback_sqs_result_transforms_restart_scope_and_one_time_completion(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'worker')
    state = callback(url, ResultSelector={'answer.$': '$.answer'}, ResultPath='$.result')
    arn = machine(api, {'Work': state})['stateMachineArn']
    execution = start(api, arn, {'input': 7})
    received = receive(sqs, url)[0]
    token = received['token']
    assert received['value'] == {'input': 7} and len(token) >= 64
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    for other, error in [(client(endpoint, account='123456789012'), 'AccessDeniedException'), (client(endpoint, region='us-west-2'), 'InvalidToken')]:
        for operation in [other.send_task_success, other.send_task_failure, other.send_task_heartbeat]:
            with pytest.raises(ClientError, match=error): operation(taskToken=token, **({'output': '{}'} if operation.__name__ == 'send_task_success' else {}))
    with pytest.raises(ClientError, match='InvalidToken'): api.send_task_heartbeat(taskToken='unknown')
    with pytest.raises(ClientError, match='InvalidOutput'): api.send_task_success(taskToken=token, output='not-json')
    with pytest.raises(ClientError, match='ValidationException'): api.send_task_success(taskToken=token, output=json.dumps('x'*262145))
    before = len(history(api, execution))
    api.send_task_heartbeat(taskToken=token)
    assert len(history(api, execution)) == before
    api.send_task_success(taskToken=token, output=json.dumps({'answer': 42, 'discarded': True}))
    assert json.loads(finished(api, execution)['output']) == {'input': 7, 'result': {'answer': 42}}
    emulator.stop()  # Retain closed-token behavior across graceful restart too.
    emulator(executable=binary)
    for operation in [api.send_task_success, api.send_task_failure, api.send_task_heartbeat]:
        with pytest.raises(ClientError, match='TaskTimedOut'): operation(taskToken=token, **({'output': '{}'} if operation.__name__ == 'send_task_success' else {}))
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
        assert db.execute('SELECT task FROM stepfunctions_callbacks').fetchone() == (None,)
    assert messages(sqs, url, wait=1) == []


def test_callback_concurrent_completion_claims_once(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'race')
    arn = machine(api, {'Work': callback(url)})['stateMachineArn']
    execution = start(api, arn)
    token = receive(sqs, url)[0]['token']
    def send(value):
        try: api.send_task_success(taskToken=token, output=json.dumps(value)); return value
        except ClientError as error:
            assert error.response['Error']['Code'] == 'TaskTimedOut'
            return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(send, range(4)))
    winners = [value for value in results if value is not None]
    assert len(winners) == 1 and json.loads(finished(api, execution)['output']) == winners[0]


def test_callback_failures_retry_with_new_token_and_catch(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'retry')
    state = callback(url, Retry=[{'ErrorEquals': ['WorkerFailure'], 'MaxAttempts': 1, 'IntervalSeconds': 1}],
        Catch=[{'ErrorEquals': ['WorkerFailure'], 'ResultPath': '$.error', 'Next': 'Caught'}])
    arn = machine(api, {'Work': state, 'Caught': {'Type': 'Succeed'}})['stateMachineArn']
    execution = start(api, arn, {'original': True})
    first = receive(sqs, url)[0]['token']
    api.send_task_failure(taskToken=first, error='WorkerFailure', cause='first failure')
    second = receive(sqs, url)[0]['token']
    assert second != first
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_heartbeat(taskToken=first)
    api.send_task_failure(taskToken=second, error='WorkerFailure', cause='final failure')
    assert json.loads(finished(api, execution)['output']) == {'original': True, 'error': {'Error': 'WorkerFailure', 'Cause': 'final failure'}}
    assert [e['type'] for e in history(api, execution)].count('TaskFailed') == 2
    execution = start(api, arn)
    token = receive(sqs, url)[0]['token']
    api.send_task_failure(taskToken=token)
    result = finished(api, execution, 'FAILED')
    assert 'error' not in result and 'cause' not in result


def test_callback_heartbeats_survive_restart_and_do_not_extend_task_timeout(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'heartbeats')
    state = callback(url, HeartbeatSecondsPath='$.heartbeat', TimeoutSecondsPath='$.timeout')
    arn = machine(api, {'Work': state})['stateMachineArn']
    execution = start(api, arn, {'heartbeat': 1, 'timeout': 4})
    token = receive(sqs, url)[0]['token']
    for _ in range(3): time.sleep(.4); api.send_task_heartbeat(taskToken=token)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    result = finished(api, execution, 'FAILED', timeout=3)
    assert result['error'] == 'States.HeartbeatTimeout'
    assert any(e['type'] == 'TaskTimedOut' for e in history(api, execution))
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=token, output='null')
    execution = start(api, arn, {'heartbeat': 1, 'timeout': 2})
    token = receive(sqs, url)[0]['token']
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        time.sleep(.3)
        try: api.send_task_heartbeat(taskToken=token)
        except ClientError as error:
            assert error.response['Error']['Code'] == 'TaskTimedOut'
            break
    assert finished(api, execution, 'FAILED')['error'] == 'States.Timeout'


@pytest.mark.parametrize('mode', ['stop', 'parent', 'sibling'])
def test_callback_cancellation_closes_tokens(emulator, mode):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'cancel')
    definition = workflow({'Work': callback(url)})
    if mode == 'parent': definition['TimeoutSeconds'] = 1
    if mode == 'sibling':
        definition = workflow({'Together': {'Type': 'Parallel', 'Branches': [definition, workflow({
            'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Fail'}, 'Fail': {'Type': 'Fail', 'Error': 'Sibling'}})], 'End': True}})
    arn = api.create_state_machine(name='workflow', definition=json.dumps(definition), roleArn=ROLE)['stateMachineArn']
    execution = start(api, arn)
    token = receive(sqs, url)[0]['token']
    if mode == 'stop': api.stop_execution(executionArn=execution)
    finished(api, execution, {'stop': 'ABORTED', 'parent': 'TIMED_OUT', 'sibling': 'FAILED'}[mode])
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=token, output='{}')


def test_callback_sns_and_map_results(emulator):
    _, endpoint, _ = emulator()
    api, sqs, sns = client(endpoint), service(endpoint, 'sqs'), service(endpoint, 'sns')
    url, queue_arn = queue(sqs, 'fanout')
    topic = sns.create_topic(Name='callbacks')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=queue_arn, Attributes={'RawMessageDelivery': 'true'})
    task = dict(callback(url), Resource='arn:aws:states:::sns:publish.waitForTaskToken',
        Parameters={'TopicArn': topic, 'Message': {'token.$': '$$.Task.Token', 'value.$': '$'}})
    arn = machine(api, {'Each': {'Type': 'Map', 'MaxConcurrency': 2, 'ItemProcessor': workflow({'Work': task}), 'End': True}})['stateMachineArn']
    execution = start(api, arn, [1, 2, 3])
    first = sorted(receive(sqs, url, 2), key=lambda item: item['value'])
    api.send_task_success(taskToken=first[1]['token'], output='20')
    third = receive(sqs, url)[0]
    api.send_task_success(taskToken=third['token'], output='30')
    api.send_task_success(taskToken=first[0]['token'], output='10')
    assert json.loads(finished(api, execution)['output']) == [10, 20, 30]


def test_callback_send_and_registration_roll_back_with_checkpoint(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'atomic')
    arn = machine(api, {'Work': callback(url)})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_callback BEFORE INSERT ON stepfunctions_callbacks BEGIN SELECT RAISE(ABORT,'callback rejected'); END")
    execution = start(api, arn)
    log = database.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'callback rejected' not in log.read_text(): time.sleep(.05)
    assert 'callback rejected' in log.read_text()
    assert messages(sqs, url, wait=1) == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_callback')
    emulator(executable=binary)
    token = receive(sqs, url)[0]['token']
    api.send_task_success(taskToken=token, output='true')
    assert json.loads(finished(api, execution)['output']) is True
    assert messages(sqs, url, wait=1) == []


def test_callback_nested_child_does_not_wait_for_child_completion_or_abort_it(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY')
    _, endpoint, _ = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'nested-callback')
    child = machine(api, {'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
        'Parameters': {'QueueUrl': url, 'MessageBody.$': 'States.JsonToString($)'}, 'Next': 'Pause'},
        'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}, name='child')['stateMachineArn']
    state = dict(callback(url), Resource='arn:aws:states:::states:startExecution.waitForTaskToken',
        Parameters={'StateMachineArn': child, 'Input': {'token.$': '$$.Task.Token', 'value.$': '$'}})
    parent = machine(api, {'Run': state}, name='parent')['stateMachineArn']
    for stop in [False, True]:
        execution = start(api, parent, {'value': 8})
        token = receive(sqs, url)[0]['token']
        if stop: api.stop_execution(executionArn=execution)
        else: api.send_task_success(taskToken=token, output='"worker result"')
        result = finished(api, execution, 'ABORTED' if stop else 'SUCCEEDED')
        if not stop: assert json.loads(result['output']) == 'worker result'
        assert all(item['status'] == 'RUNNING' for item in api.list_executions(stateMachineArn=child)['executions'])


def test_callback_saved_result_replays_after_removing_destination_module(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, database = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'saved')
    arn = machine(api, {'Work': callback(url)})['stateMachineArn']
    execution = start(api, arn)
    token = receive(sqs, url)[0]['token']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_callback_finish BEFORE UPDATE ON stepfunctions_executions WHEN NEW.status='SUCCEEDED' BEGIN SELECT RAISE(ABORT,'callback finish rejected'); END")
    api.send_task_success(taskToken=token, output='{"saved":true}')
    log = database.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'callback finish rejected' not in log.read_text(): time.sleep(.05)
    assert 'callback finish rejected' in log.read_text()
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=token, output='false')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_callback_finish')
    process, _, _ = emulator(executable=binary)
    assert json.loads(finished(api, execution)['output']) == {'saved': True}
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_heartbeat(taskToken=token)
    process.kill(); process.wait(timeout=10); emulator()
    assert messages(sqs, url, wait=1) == []


def test_callback_validation_rejects_unsupported_patterns_and_bad_heartbeat(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY'))
    api = client(endpoint)
    valid = callback(endpoint + '/000000000000/worker')
    for state in [dict(valid, HeartbeatSeconds=0), dict(valid, HeartbeatSeconds=True),
                  dict(valid, HeartbeatSeconds=2, TimeoutSeconds=2),
                  dict(valid, HeartbeatSeconds=1, HeartbeatSecondsPath='$.heartbeat'),
                  dict(valid, HeartbeatSecondsPath='not-a-path')]:
        assert api.validate_state_machine_definition(definition=json.dumps(workflow({'Work': state})))['result'] == 'FAIL'
        with pytest.raises(ClientError): machine(api, {'Work': state})
    for resource in ['arn:aws:states:::aws-sdk:sqs:sendMessage.waitForTaskToken.waitForTaskToken', 'arn:aws:states:::dynamodb:putItem.waitForTaskToken']:
        state = dict(valid, Resource=resource)
        with pytest.raises(ClientError, match='NotImplemented'):
            api.validate_state_machine_definition(definition=json.dumps(workflow({'Work': state})))
        with pytest.raises(ClientError, match='NotImplemented'): machine(api, {'Work': state})
    assert api.list_state_machines()['stateMachines'] == []


def test_callback_reply_and_parent_wakeup_commit_atomically(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'atomic-reply')
    arn = machine(api, {'Work': callback(url)})['stateMachineArn']
    execution = start(api, arn)
    token = receive(sqs, url)[0]['token']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_callback_wakeup BEFORE UPDATE OF available ON stepfunctions_executions BEGIN SELECT RAISE(ABORT,'callback wakeup rejected'); END")
    with pytest.raises(ClientError): api.send_task_success(taskToken=token, output='"not accepted"')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT outcome FROM stepfunctions_tasks').fetchone() == (None,)
        db.execute('DROP TRIGGER reject_callback_wakeup')
    api.send_task_success(taskToken=token, output='"accepted"')
    assert json.loads(finished(api, execution)['output']) == 'accepted'


@pytest.mark.parametrize('mode', ['task', 'heartbeat', 'execution'])
def test_callback_api_rejects_expired_tokens_before_the_scheduler_runs(emulator, mode):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'expired')
    arn = machine(api, {'Work': callback(url, HeartbeatSeconds=60, TimeoutSeconds=120)})['stateMachineArn']
    execution = start(api, arn)
    token = receive(sqs, url)[0]['token']
    with sqlite3.connect(database) as db:
        db.execute('UPDATE stepfunctions_executions SET available=? WHERE arn=?', (time.time()+3600, execution))
        if mode == 'task': db.execute('UPDATE stepfunctions_tasks SET deadline=0')
        elif mode == 'heartbeat': db.execute('UPDATE stepfunctions_callbacks SET heartbeat=0')
        else: db.execute('UPDATE stepfunctions_executions SET created=0 WHERE arn=?', (execution,))
    for operation in [api.send_task_heartbeat, api.send_task_success, api.send_task_failure]:
        with pytest.raises(ClientError, match='TaskTimedOut'): operation(taskToken=token, **({'output': '{}'} if operation.__name__ == 'send_task_success' else {}))
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    with sqlite3.connect(database) as db: assert db.execute('SELECT outcome FROM stepfunctions_tasks').fetchone() == (None,)


def test_callback_submission_schema_migration_keeps_native_tokens_live(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'migration')
    arn = machine(api, {'Work': callback(url, HeartbeatSeconds=10, TimeoutSeconds=30)})['stateMachineArn']
    execution = start(api, arn)
    token = receive(sqs, url)[0]['token']
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('ALTER TABLE stepfunctions_callbacks DROP COLUMN submitted')
    emulator(executable=binary)
    api.send_task_heartbeat(taskToken=token)
    api.send_task_success(taskToken=token, output='"migrated"')
    assert json.loads(finished(api, execution)['output']) == 'migrated'


@pytest.mark.parametrize("nested_branches", [False, True])
def test_waiting_callbacks_do_not_starve_later_parallel_branches(emulator, nested_branches):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_TERRAFORM_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'fair-branches')
    branches = [workflow({'Work': dict(callback(url), Parameters={
        'QueueUrl': url, 'MessageBody': {'token.$': '$$.Task.Token', 'value': i}})}) for i in range(205)]
    if nested_branches:
        branches = [workflow({'Inner': {'Type': 'Parallel', 'Branches': [branch], 'End': True}}) for branch in branches]
    arn = machine(api, {'Together': {'Type': 'Parallel', 'Branches': branches, 'End': True}})['stateMachineArn']
    execution = start(api, arn)
    items = receive(sqs, url, 205)
    assert len({item['token'] for item in items}) == 205
    for item in items: api.send_task_success(taskToken=item['token'], output=json.dumps(item['value']))
    assert json.loads(finished(api, execution)['output']) == ([[i] for i in range(205)] if nested_branches else list(range(205)))


@pytest.mark.parametrize('destination', ['sqs', 'sns', 'eventbridge', 'dynamodb', 'cloudwatch'])
def test_sdk_callback_waits_for_explicit_result(emulator, destination):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    if destination in ('sqs', 'sns', 'eventbridge'):
        sqs = service(endpoint, 'sqs')
        url, target = queue(sqs, 'callback')
        if destination == 'sqs':
            action = 'sendMessage'
            params = {'QueueUrl': url, 'MessageBody.$': '$$.Task.Token'}
        elif destination == 'sns':
            sns = service(endpoint, 'sns')
            topic = sns.create_topic(Name='callback')['TopicArn']
            sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=target, Attributes={'RawMessageDelivery': 'true'})
            action = 'publish'
            params = {'TopicArn': topic, 'Message.$': '$$.Task.Token'}
        else:
            events = service(endpoint, 'events')
            events.put_rule(Name='callback', EventPattern='{"source":["jobs"]}')
            events.put_targets(Rule='callback', Targets=[{'Id': 'queue', 'Arn': target}])
            action = 'putEvents'
            params = {'Entries': [{'Source': 'jobs', 'DetailType': 'Cleanup',
                                  'Detail.$': 'States.JsonToString($$.Task)'}]}
    elif destination == 'dynamodb':
        db = service(endpoint, 'dynamodb')
        db.create_table(TableName='jobs', BillingMode='PAY_PER_REQUEST',
            AttributeDefinitions=[{'AttributeName': 'id', 'AttributeType': 'S'}],
            KeySchema=[{'AttributeName': 'id', 'KeyType': 'HASH'}])
        action = 'putItem'
        params = {'TableName': 'jobs', 'Item': {'id': {'S': 'job'}, 'token': {'S.$': '$$.Task.Token'}}}
    else:
        action = 'putMetricData'
        params = {'Namespace': 'Jobs', 'MetricData': [{'MetricName': 'Pending', 'Value': 1,
            'Dimensions': [{'Name': 'Job', 'Value.$': '$$.Task.Token'}]}]}
    resource = f'arn:aws:states:::aws-sdk:{destination}:{action}.waitForTaskToken'
    arn = machine(api, {'Dispatch': {'Type': 'Task', 'Resource': resource,
                  'Parameters': params, 'TimeoutSeconds': 30, 'End': True}})['stateMachineArn']
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskSubmitted')
    if destination == 'dynamodb':
        token = db.get_item(TableName='jobs', Key={'id': {'S': 'job'}})['Item']['token']['S']
    elif destination == 'cloudwatch':
        metrics = service(endpoint, 'cloudwatch').list_metrics(Namespace='Jobs')['Metrics']
        token = metrics[0]['Dimensions'][0]['Value']
    else:
        token = messages(sqs, url, wait=5)[0]['Body']
        if destination == 'eventbridge':
            token = json.loads(token)['detail']['Token']
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    api.send_task_success(taskToken=token, output='{"done":true}')
    assert json.loads(finished(api, execution)['output']) == {'done': True}

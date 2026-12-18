import json
import os
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_sns import client as service, queue, messages

ROLE = 'arn:aws:iam::000000000000:role/workflows'


def client(endpoint, account='test', region='us-east-1'):
    return boto3.client('stepfunctions', endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}, parameter_validation=False, inject_host_prefix=False))


def machine(api, states=None, name='workflow', **kwargs):
    states = states or {'Done': {'Type': 'Pass', 'End': True}}
    definition = {'StartAt': next(iter(states)), 'States': states}
    return api.create_state_machine(name=name, definition=json.dumps(definition), roleArn=ROLE, **kwargs)


def start(api, arn, value=None, **kwargs):
    return api.start_execution(stateMachineArn=arn, input=json.dumps({} if value is None else value), **kwargs)['executionArn']


def finished(api, arn, status='SUCCEEDED', timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = api.describe_execution(executionArn=arn)
        if result['status'] != 'RUNNING':
            assert result['status'] == status, result
            return result
        time.sleep(.05)
    raise AssertionError(result)


def history(api, arn):
    return [item for page in api.get_paginator('get_execution_history').paginate(executionArn=arn) for item in page['events']]


def wait_for_history(api, arn, kind):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        events = history(api, arn)
        if any(e['type'] == kind for e in events): return events
        time.sleep(.05)
    raise AssertionError(events)


def test_machine_tags_versions_aliases_scope_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    created = machine(api, publish=True, versionDescription='initial', tags=[{'key': 'Owner', 'value': 'team'}])
    arn, v1 = created['stateMachineArn'], created['stateMachineVersionArn']
    assert machine(api, tracingConfiguration={})['stateMachineArn'] == arn
    assert api.publish_state_machine_version(stateMachineArn=arn, description='ignored')['stateMachineVersionArn'] == v1
    alias = api.create_state_machine_alias(name='live', routingConfiguration=[{'stateMachineVersionArn': v1, 'weight': 100}])['stateMachineAliasArn']
    api.tag_resource(resourceArn=arn, tags=[{'key': 'Environment', 'value': 'dev'}]); api.untag_resource(resourceArn=arn, tagKeys=['Owner'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key': 'Environment', 'value': 'dev'}]
    with pytest.raises(ClientError, match='ConflictException'): api.delete_state_machine_version(stateMachineVersionArn=v1)
    changed = {'StartAt': 'Done', 'States': {'Done': {'Type': 'Pass', 'Result': {'version': 2}, 'End': True}}}
    v2 = api.update_state_machine(stateMachineArn=arn, definition=json.dumps(changed), publish=True)['stateMachineVersionArn']
    assert json.loads(api.describe_state_machine(stateMachineArn=v1)['definition']) != changed
    api.update_state_machine_alias(stateMachineAliasArn=alias, routingConfiguration=[{'stateMachineVersionArn': v2, 'weight': 100}], description='second')
    assert json.loads(finished(api, start(api, alias))['output']) == {'version': 2}
    first = api.list_state_machine_versions(stateMachineArn=arn, maxResults=1)
    versions = [first, api.list_state_machine_versions(stateMachineArn=arn, maxResults=1, nextToken=first['nextToken'])]
    assert [v['stateMachineVersionArn'] for p in versions for v in p['stateMachineVersions']] == [v2, v1]
    with pytest.raises(ClientError, match='InvalidToken'): api.list_state_machine_aliases(stateMachineArn=arn, nextToken=versions[0]['nextToken'])
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_state_machine_alias(stateMachineAliasArn=alias)['description'] == 'second'
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key': 'Environment', 'value': 'dev'}]
    for other in [client(endpoint, account='123456789012'), client(endpoint, region='eu-west-1')]:
        assert other.list_state_machines()['stateMachines'] == []
        with pytest.raises(ClientError): other.describe_state_machine(stateMachineArn=arn)
    api.delete_state_machine_alias(stateMachineAliasArn=alias)
    api.delete_state_machine_version(stateMachineVersionArn=v2)
    v3 = api.update_state_machine(stateMachineArn=arn, definition=json.dumps(changed), publish=True)['stateMachineVersionArn']
    assert v3.endswith(':3')
    api.delete_state_machine(stateMachineArn=arn)
    assert api.list_state_machines()['stateMachines'] == []


def test_pass_parameters_paths_intrinsics_choice_and_context(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    states = {
        'Prepare': {'Type': 'Pass', 'InputPath': '$.payload', 'Parameters': {
            'message.$': "States.Format('order {}', $.id)", 'encoded.$': 'States.JsonToString($.items)',
            'first.$': 'States.ArrayGetItem($.items, 0)', 'count.$': 'States.ArrayLength($.items)',
            'values.$': '$.items[*].value', 'nested.$': "States.StringToJson(States.JsonToString($.items))",
            'sum.$': 'States.MathAdd($.number, 2)', 'execution.$': '$$.Execution.Name', 'field.$': "$['space key']",
        }, 'ResultPath': '$.prepared', 'Next': 'Choose'},
        'Choose': {'Type': 'Choice', 'Choices': [{'And': [
            {'Variable': '$.prepared.count', 'NumericEquals': 2},
            {'Variable': '$.prepared.message', 'StringMatches': 'order *'},
            {'Variable': '$.missing', 'IsPresent': False},
        ], 'Next': 'Success'}], 'Default': 'Failure'},
        'Success': {'Type': 'Succeed', 'OutputPath': '$.prepared'},
        'Failure': {'Type': 'Fail', 'Error': 'WrongBranch', 'Cause': 'Choice did not match'},
    }
    arn = machine(api, states)['stateMachineArn']
    output = json.loads(finished(api, start(api, arn, {'payload': {'id': 7, 'items': [{'value': 1}, {'value': 2}], 'number': 3, 'space key': 'quoted'}}, name='paths'))['output'])
    assert output == {'message': 'order 7', 'encoded': '[{"value":1},{"value":2}]', 'first': {'value': 1}, 'count': 2, 'values': [1, 2], 'nested': [{'value': 1}, {'value': 2}], 'sum': 5, 'execution': 'paths', 'field': 'quoted'}


def test_real_sqs_sns_and_dynamodb_tasks(emulator):
    _, endpoint, _ = emulator(); api, sqs, sns, db = client(endpoint), service(endpoint, 'sqs'), service(endpoint, 'sns'), service(endpoint, 'dynamodb')
    direct, _ = queue(sqs, 'workflow-direct'); notified, qarn = queue(sqs, 'workflow-notifications')
    topic = sns.create_topic(Name='workflow')['TopicArn']; sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=qarn, Attributes={'RawMessageDelivery': 'true'})
    db.create_table(TableName='orders', KeySchema=[{'AttributeName': 'id', 'KeyType': 'HASH'}], AttributeDefinitions=[{'AttributeName': 'id', 'AttributeType': 'S'}], BillingMode='PAY_PER_REQUEST')
    states = {
        'Write': {'Type': 'Task', 'Resource': 'arn:aws:states:::dynamodb:putItem', 'Parameters': {'TableName': 'orders', 'Item': {'id': {'S.$': '$.id'}, 'state': {'S': 'created'}}}, 'ResultPath': None, 'Next': 'Queue'},
        'Queue': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': direct, 'MessageBody.$': '$'}, 'ResultSelector': {'id.$': '$.MessageId'}, 'ResultPath': '$.sent', 'Next': 'Notify'},
        'Notify': {'Type': 'Task', 'Resource': 'arn:aws:states:::sns:publish', 'Parameters': {'TopicArn': topic, 'Message.$': "States.Format('created {}', $.id)"}, 'ResultPath': None, 'Next': 'Read'},
        'Read': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:dynamodb:getItem', 'Parameters': {'TableName': 'orders', 'Key': {'id': {'S.$': '$.id'}}}, 'OutputPath': '$.Item', 'End': True},
    }
    arn = machine(api, states)['stateMachineArn']; execution = start(api, arn, {'id': '42'})
    assert json.loads(finished(api, execution)['output']) == {'id': {'S': '42'}, 'state': {'S': 'created'}}
    assert json.loads(messages(sqs, direct, wait=5)[0]['Body']) == {'id': '42'}
    assert messages(sqs, notified, wait=5)[0]['Body'] == 'created 42'
    events = history(api, execution)
    entered = next(event['stateEnteredEventDetails'] for event in events if event['type'] == 'TaskStateEntered')
    exited = next(event['stateExitedEventDetails'] for event in events if event['type'] == 'TaskStateExited')
    assert entered['name'] == exited['name'] == 'Write'
    assert json.loads(entered['input']) == json.loads(exited['output']) == {'id': '42'}
    assert entered['inputDetails'] == exited['outputDetails'] == {'truncated': False}
    assert [e['id'] for e in events] == list(range(1, len(events) + 1))
    assert [e['previousEventId'] for e in events] == list(range(len(events)))
    assert len([e for e in events if e['type'] == 'TaskSucceeded']) == 4
    page = api.get_execution_history(executionArn=execution, maxResults=2, includeExecutionData=False)
    assert all('input' not in v for e in page['events'] for v in e.values() if isinstance(v, dict))
    with pytest.raises(ClientError, match='InvalidToken'): api.get_execution_history(executionArn=execution, nextToken=page['nextToken'], reverseOrder=True)


def test_wait_snapshot_idempotence_stop_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    states = {'Pause': {'Type': 'Wait', 'Seconds': 2, 'Next': 'Finish'}, 'Finish': {'Type': 'Pass', 'Result': 'original', 'End': True}}
    arn = machine(api, states, publish=True)['stateMachineArn']
    execution = start(api, arn, {'value': 1}, name='same')
    assert start(api, arn, {'value': 1}, name='same') == execution
    with pytest.raises(ClientError, match='ExecutionAlreadyExists'): start(api, arn, {'value': 2}, name='same')
    wait_for_history(api, execution, 'WaitStateEntered')
    stopped = start(api, arn, name='stopped')
    api.update_state_machine(stateMachineArn=arn, definition=json.dumps({'StartAt': 'Finish', 'States': {'Finish': {'Type': 'Pass', 'Result': 'updated', 'End': True}}}))
    api.stop_execution(executionArn=stopped, error='Cancelled', cause='test cancellation')
    process.kill(); process.wait(timeout=10); emulator()
    assert json.loads(finished(api, execution)['output']) == 'original'
    assert finished(api, stopped, 'ABORTED')['error'] == 'Cancelled'
    assert json.loads(api.describe_state_machine_for_execution(executionArn=execution)['definition'])['States']['Finish']['Result'] == 'original'
    assert len([e for e in history(api, execution) if e['type'] == 'WaitStateEntered']) == 1
    with pytest.raises(ClientError, match='ExecutionAlreadyExists'): start(api, arn, {'value': 1}, name='same')


def test_retry_catch_and_timeout_survive_restart(emulator):
    process, endpoint, _ = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url = endpoint + '/000000000000/later'
    states = {'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': url, 'MessageBody.$': '$$.State.RetryCount'}, 'Retry': [{'ErrorEquals': ['States.ALL'], 'IntervalSeconds': 2, 'MaxAttempts': 2}], 'End': True}}
    arn = machine(api, states)['stateMachineArn']; execution = start(api, arn)
    wait_for_history(api, execution, 'TaskFailed')
    process.kill(); process.wait(timeout=10); emulator(); queue(sqs, 'later')
    finished(api, execution)
    assert messages(sqs, url, wait=5)[0]['Body'] == '1'
    assert len([e for e in history(api, execution) if e['type'] == 'TaskScheduled']) == 2
    states['Send']['Parameters']['QueueUrl'] = endpoint + '/000000000000/missing'
    states['Send']['Retry'] = [{'ErrorEquals': ['States.ALL'], 'MaxAttempts': 0}]
    states['Send']['Catch'] = [{'ErrorEquals': ['States.ALL'], 'ResultPath': '$.failure', 'Next': 'Recovered'}]
    states['Recovered'] = {'Type': 'Pass', 'End': True}
    caught = machine(api, states, name='catch')['stateMachineArn']
    result = json.loads(finished(api, start(api, caught, {'original': True}))['output'])
    assert result['original'] and result['failure']['Error'].startswith('SQS.')
    timeout = {'TimeoutSeconds': 1, 'StartAt': 'Pause', 'States': {'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}}
    timeout_arn = api.create_state_machine(name='timeout', definition=json.dumps(timeout), roleArn=ROLE)['stateMachineArn']
    assert finished(api, start(api, timeout_arn), 'TIMED_OUT', timeout=3)['error'] == 'States.Timeout'


def test_runtime_path_errors_do_not_match_states_all(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    states = {'Bad': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl.$': '$.absent'}, 'Catch': [{'ErrorEquals': ['States.ALL'], 'Next': 'Caught'}], 'End': True}, 'Caught': {'Type': 'Succeed'}}
    arn = machine(api, states)['stateMachineArn']
    assert finished(api, start(api, arn), 'FAILED')['error'] == 'States.Runtime'
    states = {'TooBig': {'Type': 'Pass', 'Parameters': {'one.$': '$.value', 'two.$': '$.value'}, 'End': True}}
    arn = machine(api, states, name='large')['stateMachineArn']
    assert finished(api, start(api, arn, {'value': 'x' * 140000}), 'FAILED')['error'] == 'States.DataLimitExceeded'


def test_task_and_workflow_checkpoint_commit_together(emulator):
    process, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'atomic-workflow')
    arn = machine(api, {'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': url, 'MessageBody': 'once'}, 'End': True}})['stateMachineArn']
    with sqlite3.connect(state_file) as db: db.execute("CREATE TRIGGER fail_workflow_checkpoint BEFORE UPDATE ON stepfunctions_executions BEGIN SELECT RAISE(ABORT,'injected workflow checkpoint failure'); END")
    execution = start(api, arn)
    log = state_file.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'injected workflow checkpoint failure' not in log.read_text(): time.sleep(.05)
    assert 'injected workflow checkpoint failure' in log.read_text()
    assert messages(sqs, url, wait=1) == []
    assert [e['type'] for e in history(api, execution)] == ['ExecutionStarted']
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state_file) as db: db.execute('DROP TRIGGER fail_workflow_checkpoint')
    emulator(); finished(api, execution)
    assert messages(sqs, url, wait=5)[0]['Body'] == 'once'
    assert messages(sqs, url, wait=1) == []


def test_definition_validation_and_explicit_unsupported_features(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    for definition in ['{', '{}', json.dumps({'StartAt': 'Missing', 'States': {'Done': {'Type': 'Succeed'}}}), json.dumps({'StartAt': 'Done', 'States': {'Done': {'Type': 'Pass', 'Next': 'missing'}}})]:
        assert api.validate_state_machine_definition(definition=definition)['result'] == 'FAIL'
        with pytest.raises(ClientError, match='InvalidDefinition'): api.create_state_machine(name='invalid', definition=definition, roleArn=ROLE)
    processor = {'ProcessorConfig': {'Mode': 'DISTRIBUTED'}, 'StartAt': 'Done', 'States': {'Done': {'Type': 'Succeed'}}}
    with pytest.raises(ClientError, match='InvalidDefinition.*STANDARD or EXPRESS'):
        machine(api, {'MissingExecutionType': {'Type': 'Map', 'ItemProcessor': processor, 'End': True}})
    with pytest.raises(ClientError, match='NotImplemented'):
        machine(api, {'Unsupported': {'Type': 'Task', 'Resource': 'arn:aws:states:::batch:submitJob', 'End': True}})
    with pytest.raises(ClientError, match='ValidationException'): machine(api, type='INVALID')
    assert api.list_state_machines()['stateMachines'] == []


def test_workflow_only_build_preserves_pending_task_and_other_modules(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'modular-workflow')
    arn = machine(api, {'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': url, 'MessageBody': 'preserved'}, 'End': True}})['stateMachineArn']
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskStateEntered')
    process.kill(); process.wait(timeout=10); emulator()
    finished(api, execution)
    assert messages(sqs, url, wait=5)[0]['Body'] == 'preserved'
    assert len([e for e in history(api, execution) if e['type'] == 'TaskScheduled']) == 1


def test_dynamodb_conditional_failure_is_caught_without_mutating_item(emulator):
    _, endpoint, _ = emulator(); api, db = client(endpoint), service(endpoint, 'dynamodb')
    db.create_table(TableName='conditional', KeySchema=[{'AttributeName': 'id', 'KeyType': 'HASH'}], AttributeDefinitions=[{'AttributeName': 'id', 'AttributeType': 'S'}], BillingMode='PAY_PER_REQUEST')
    item = {'id': {'S': 'existing'}, 'value': {'N': '1'}}
    db.put_item(TableName='conditional', Item=item)
    states = {
        'Write': {'Type': 'Task', 'Resource': 'arn:aws:states:::dynamodb:putItem', 'Parameters': {'TableName': 'conditional', 'Item': {'id': {'S': 'existing'}, 'value': {'N': '2'}}, 'ConditionExpression': 'attribute_not_exists(id)'}, 'Catch': [{'ErrorEquals': ['DynamoDB.ConditionalCheckFailedException'], 'Next': 'Caught'}], 'End': True},
        'Caught': {'Type': 'Pass', 'Result': 'caught', 'End': True},
    }
    arn = machine(api, states)['stateMachineArn']
    assert json.loads(finished(api, start(api, arn))['output']) == 'caught'
    assert db.get_item(TableName='conditional', Key={'id': {'S': 'existing'}})['Item'] == item


def test_retry_waits_respect_execution_timeout(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    definition = {'TimeoutSeconds': 1, 'StartAt': 'Send', 'States': {'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': endpoint + '/000000000000/missing', 'MessageBody': 'pending'}, 'Retry': [{'ErrorEquals': ['States.ALL'], 'IntervalSeconds': 60}], 'End': True}}}
    arn = api.create_state_machine(name='retry-timeout', roleArn=ROLE, definition=json.dumps(definition))['stateMachineArn']
    execution = start(api, arn)
    result = finished(api, execution, 'TIMED_OUT', timeout=3)
    assert (result['stopDate'] - result['startDate']).total_seconds() < 2
    assert len([e for e in history(api, execution) if e['type'] == 'TaskFailed']) == 1


def test_scalar_task_input_and_invalid_parameters_fail_without_server_crash(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    with pytest.raises(ClientError, match='InvalidDefinition'):
        machine(api, {'Bad': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': 'scalar', 'End': True}})
    arn = machine(api, {'Bad': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'End': True}})['stateMachineArn']
    assert finished(api, start(api, arn, 'scalar'), 'FAILED')['error'] == 'States.Runtime'
    assert api.describe_state_machine(stateMachineArn=arn)['status'] == 'ACTIVE'


def test_workflow_only_build_creates_only_its_own_tables(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    _, endpoint, state_file = emulator(executable=binary); api = client(endpoint)
    arn = machine(api)['stateMachineArn']; finished(api, start(api, arn))
    import requests
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'states': 'running'}
    with sqlite3.connect(state_file) as db:
        # Workflow task and metric outboxes do not require destination service tables.
        assert {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")} == {'stepfunctions_iam_sources', 'stepfunctions_machines', 'stepfunctions_versions', 'stepfunctions_aliases', 'stepfunctions_executions', 'stepfunctions_history', 'stepfunctions_tasks', 'stepfunctions_map_runs', 'stepfunctions_map_children', 'stepfunctions_map_exports', 'stepfunctions_callbacks', 'stepfunctions_activities', 'stepfunctions_events', 'stepfunctions_execution_logs', 'stepfunctions_log_events', 'stepfunctions_ecs', 'service_metric_owners', 'service_metric_pending', 'sqlite_sequence', 'discovered_credentials'}


def test_alias_pins_running_version_and_machine_deletion_keeps_execution(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    states = {'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Finish'}, 'Finish': {'Type': 'Pass', 'Result': 1, 'End': True}}
    created = machine(api, states, publish=True); arn, v1 = created['stateMachineArn'], created['stateMachineVersionArn']
    states['Finish']['Result'] = 2
    v2 = api.update_state_machine(stateMachineArn=arn, definition=json.dumps({'StartAt': 'Pause', 'States': states}), publish=True)['stateMachineVersionArn']
    alias = api.create_state_machine_alias(name='live', routingConfiguration=[{'stateMachineVersionArn': v1, 'weight': 100}, {'stateMachineVersionArn': v2, 'weight': 0}])['stateMachineAliasArn']
    first = start(api, alias, name='first')
    wait_for_history(api, first, 'WaitStateEntered')
    api.update_state_machine_alias(stateMachineAliasArn=alias, routingConfiguration=[{'stateMachineVersionArn': v2, 'weight': 100}])
    second = start(api, alias, name='second')
    assert len(api.list_executions(stateMachineArn=alias)['executions']) == 2
    assert [e['executionArn'] for e in api.list_executions(stateMachineArn=v1)['executions']] == [first]
    api.delete_state_machine(stateMachineArn=arn)
    original = finished(api, first); updated = finished(api, second)
    assert json.loads(original['output']) == 1 and json.loads(updated['output']) == 2
    assert original['stateMachineVersionArn'] == v1 and original['stateMachineAliasArn'] == alias


def test_history_reads_state_details_from_earlier_databases(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint)
    arn = machine(api)['stateMachineArn']
    execution = start(api, arn, {'preserved': True})
    finished(api, execution)
    with sqlite3.connect(database) as db:
        rows = db.execute('SELECT id,document FROM stepfunctions_history WHERE execution=?', (execution,)).fetchall()
        for event_id, raw in rows:
            event = json.loads(raw)
            for old, new in [('passStateEnteredEventDetails', 'stateEnteredEventDetails'), ('passStateExitedEventDetails', 'stateExitedEventDetails')]:
                if new in event: event[old] = event.pop(new)
            db.execute('UPDATE stepfunctions_history SET document=? WHERE execution=? AND id=?', (json.dumps(event), execution, event_id))
    process.kill(); process.wait(timeout=10); emulator()
    events = history(api, execution)
    assert json.loads(next(e['stateEnteredEventDetails']['input'] for e in events if e['type'] == 'PassStateEntered')) == {'preserved': True}
    assert json.loads(next(e['stateExitedEventDetails']['output'] for e in events if e['type'] == 'PassStateExited')) == {'preserved': True}
    hidden = api.get_execution_history(executionArn=execution, includeExecutionData=False)['events']
    for event in hidden:
        for key in ['stateEnteredEventDetails', 'stateExitedEventDetails']:
            if key in event:
                assert 'input' not in event[key] and 'output' not in event[key]
                assert event[key]['name'] == 'Done'


def test_execution_status_filters_validate_and_follow_transitions_after_restart(emulator):
    binary = os.environ.get("AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    arn = machine(api, {'Wait': {'Type': 'Wait', 'Seconds': 300, 'End': True}})['stateMachineArn']
    executions = [start(api, arn, name=f'waiting-{index}') for index in range(3)]
    api.stop_execution(executionArn=executions[0])
    arguments = {'stateMachineArn': arn, 'statusFilter': 'RUNNING', 'maxResults': 1}
    page = api.list_executions(**arguments)
    assert len(page['executions']) == 1 and page['executions'][0]['status'] == 'RUNNING'
    with pytest.raises(ClientError, match='InvalidToken'):
        api.list_executions(**{**arguments, 'statusFilter': 'ABORTED'}, nextToken=page['nextToken'])
    for status in ['', 'succeeded', 'UNKNOWN', ' RUNNING ', 1, [], {}]:
        with pytest.raises(ClientError) as caught:
            api.list_executions(stateMachineArn=arn, statusFilter=status)
        assert caught.value.response['Error']['Code'] == 'ValidationException'
        assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] == 400
    assert {e['executionArn'] for e in api.list_executions(stateMachineArn=arn)['executions']} == set(executions)
    with pytest.raises(ClientError, match='ValidationException'):
        api.list_executions(stateMachineArn=arn, statusFilter='PENDING_REDRIVE')
    for status in ['SUCCEEDED', 'TIMED_OUT', 'FAILED']:
        assert api.list_executions(stateMachineArn=arn, statusFilter=status)['executions'] == []
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    rest = api.list_executions(**arguments, nextToken=page['nextToken'])
    assert not rest.get('nextToken')
    assert {e['executionArn'] for e in page['executions'] + rest['executions']} == set(executions[1:])
    for execution in executions[1:]:
        api.stop_execution(executionArn=execution)
    assert api.list_executions(stateMachineArn=arn, statusFilter='RUNNING')['executions'] == []
    assert {e['executionArn'] for e in api.list_executions(stateMachineArn=arn, statusFilter='ABORTED')['executions']} == set(executions)


@pytest.mark.parametrize('resource',['sns:publish','aws-sdk:sns:publish','sns:publish.waitForTaskToken'])
def test_sns_task_attributes_survive_delivery_and_filtering(emulator,resource):
    _,endpoint,_=emulator();api,sns,sqs=client(endpoint),service(endpoint,'sns'),service(endpoint,'sqs')
    topic=sns.create_topic(Name='attributes')['TopicArn']
    raw_url,raw_arn=queue(sqs,'raw');filtered_url,filtered_arn=queue(sqs,'filtered')
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=raw_arn,Attributes={'RawMessageDelivery':'true'})
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=filtered_arn,Attributes={'FilterPolicy':json.dumps({'category':['orders'],'total':[{'numeric':['>=',2]}]})})
    attrs={'category':{'DataType':'String','StringValue.$':'$.category'},'total':{'DataType':'Number','StringValue':'2.5'},'blob':{'DataType':'Binary','BinaryValue':'AP8='}}
    params={'TopicArn':topic,'Message':'created','MessageAttributes':attrs}
    callback=resource.endswith('.waitForTaskToken')
    if callback:params['Message']={'token.$':'$$.Task.Token'}
    arn=machine(api,{'Notify':{'Type':'Task','Resource':'arn:aws:states:::'+resource,'Parameters':params,'End':True}})['stateMachineArn']
    execution=start(api,arn,{'category':'orders'})
    delivered=messages(sqs,raw_url,wait=5);assert len(delivered)==1
    assert delivered[0].get('MessageAttributes')=={'category':{'DataType':'String','StringValue':'orders'},'total':{'DataType':'Number','StringValue':'2.5'},'blob':{'DataType':'Binary','BinaryValue':b'\x00\xff'}}
    filtered=messages(sqs,filtered_url,wait=5);assert len(filtered)==1
    assert json.loads(filtered[0]['Body'])['MessageAttributes']=={'category':{'Type':'String','Value':'orders'},'total':{'Type':'Number','Value':'2.5'},'blob':{'Type':'Binary','Value':'AP8='}}
    if callback:api.send_task_success(taskToken=json.loads(delivered[0]['Body'])['token'],output='true')
    finished(api,execution)


@pytest.mark.parametrize('attributes',[None,[],{'':{'DataType':'String','StringValue':'x'}},{'bad':{'DataType':'Number','StringValue':'NaN'}},{'bad':{'DataType':'Binary','BinaryValue':'not-base64'}},{'bad':'value'}])
def test_sns_task_rejects_invalid_attributes_before_publishing(emulator,attributes):
    _,endpoint,_=emulator();api,sns,sqs=client(endpoint),service(endpoint,'sns'),service(endpoint,'sqs')
    topic=sns.create_topic(Name='invalid')['TopicArn'];url,queue_arn=queue(sqs,'invalid')
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=queue_arn,Attributes={'RawMessageDelivery':'true'})
    arn=machine(api,{'Notify':{'Type':'Task','Resource':'arn:aws:states:::sns:publish','Parameters':{'TopicArn':topic,'Message':'must not arrive','MessageAttributes':attributes},'End':True}})['stateMachineArn']
    result=finished(api,start(api,arn),status='FAILED')
    assert result['error'].startswith('SNS.InvalidParameter'),result
    assert messages(sqs,url,wait=1)==[]

import concurrent.futures
import json
import os
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_stepfunctions import machine, start, finished, history, wait_for_history, ROLE
from test_stepfunctions_branches import workflow


def client(endpoint, account='test', region='us-east-1'):
    return boto3.client('stepfunctions', endpoint_url=endpoint, region_name=region,
        aws_access_key_id=account, aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}, parameter_validation=False, read_timeout=70))


def activity(api, name='worker', **options):
    return api.create_activity(name=name, **options)['activityArn']


def task(arn, **options):
    return dict(Type='Task', Resource=arn, End=True, **options)


def test_activity_catalog_tags_idempotence_scope_pagination_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    created = api.create_activity(name='first', tags=[{'key': 'Owner', 'value': 'original'}])
    arn = created['activityArn']
    repeated = api.create_activity(name='first', tags=[{'key': 'Owner', 'value': 'ignored'}])
    assert repeated['activityArn'] == arn and repeated['creationDate'] == created['creationDate']
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key': 'Owner', 'value': 'original'}]
    api.tag_resource(resourceArn=arn, tags=[{'key': 'Environment', 'value': 'local'}])
    api.untag_resource(resourceArn=arn, tagKeys=['Owner'])
    for n in ['second', 'third']: activity(api, n)
    pages = list(api.get_paginator('list_activities').paginate(PaginationConfig={'PageSize': 1}))
    assert [item['name'] for page in pages for item in page['activities']] == ['first', 'second', 'third']
    with pytest.raises(ClientError, match='InvalidToken'): api.list_state_machines(nextToken=pages[0]['nextToken'])
    for other in [client(endpoint, account='123456789012'), client(endpoint, region='us-west-2')]:
        assert other.list_activities()['activities'] == []
        with pytest.raises(ClientError, match='InvalidArn'): other.describe_activity(activityArn=arn)
        with pytest.raises(ClientError, match='InvalidToken'): other.list_activities(nextToken=pages[0]['nextToken'])
    with pytest.raises(ClientError, match='NotImplemented'): activity(api, 'encrypted', encryptionConfiguration={'type': 'CUSTOMER_MANAGED_KMS_KEY', 'kmsKeyId': 'unsupported'})
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.describe_activity(activityArn=arn)['name'] == 'first'
    assert api.describe_activity(activityArn=arn)['encryptionConfiguration'] == {'type': 'AWS_OWNED_KEY'}
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key': 'Environment', 'value': 'local'}]
    api.delete_activity(activityArn=arn); api.delete_activity(activityArn=arn)
    with pytest.raises(ClientError, match='ActivityDoesNotExist'): api.get_activity_task(activityArn=arn)


def test_activity_long_poll_claim_input_and_history(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    state = task(arn, Parameters={'value.$': '$.value'}, ResultPath='$.answer')
    machine_arn = machine(api, {'Work': state})['stateMachineArn']
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(api.get_activity_task, activityArn=arn, workerName='local worker')
        time.sleep(.2)
        assert not waiting.done()
        execution = start(api, machine_arn, {'value': 3, 'original': True})
        job = waiting.result(timeout=5)
    assert json.loads(job['input']) == {'value': 3} and job['taskToken']
    api.send_task_success(taskToken=job['taskToken'], output='{"result":9}')
    assert json.loads(finished(api, execution)['output']) == {'value': 3, 'original': True, 'answer': {'result': 9}}
    events = history(api, execution)
    assert [event['type'] for event in events] == ['ExecutionStarted', 'TaskStateEntered', 'ActivityScheduled', 'ActivityStarted', 'ActivitySucceeded', 'TaskStateExited', 'ExecutionSucceeded']
    assert events[2]['activityScheduledEventDetails']['resource'] == arn
    assert json.loads(events[2]['activityScheduledEventDetails']['input']) == {'value': 3}
    assert events[3]['activityStartedEventDetails']['workerName'] == 'local worker'
    assert json.loads(events[4]['activitySucceededEventDetails']['output']) == {'result': 9}


def test_activity_scalar_payloads_and_empty_failure(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    machine_arn = machine(api, {'Work': task(arn)})['stateMachineArn']
    for value in [None, False, 7, 'text', [1, 2]]:
        execution = api.start_execution(stateMachineArn=machine_arn, input=json.dumps(value))['executionArn']
        job = api.get_activity_task(activityArn=arn)
        assert json.loads(job['input']) == value
        api.send_task_success(taskToken=job['taskToken'], output=json.dumps(value))
        assert json.loads(finished(api, execution)['output']) == value
    execution = start(api, machine_arn)
    job = api.get_activity_task(activityArn=arn)
    api.send_task_failure(taskToken=job['taskToken'])
    result = finished(api, execution, 'FAILED')
    assert 'error' not in result and 'cause' not in result


def test_activity_queued_time_does_not_spend_task_or_heartbeat_timeout(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    machine_arn = machine(api, {'Work': task(arn, HeartbeatSeconds=1, TimeoutSeconds=3)})['stateMachineArn']
    execution = start(api, machine_arn)
    wait_for_history(api, execution, 'ActivityScheduled')
    time.sleep(3.2)
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    assert not any(event['type'] == 'ActivityStarted' for event in history(api, execution))
    job = api.get_activity_task(activityArn=arn)
    for _ in range(4): time.sleep(.4); api.send_task_heartbeat(taskToken=job['taskToken'])
    api.send_task_success(taskToken=job['taskToken'], output='true')
    assert json.loads(finished(api, execution)['output']) is True
    short = machine(api, {'Work': task(arn, TimeoutSeconds=1)}, name='short')['stateMachineArn']
    execution = start(api, short)
    job = api.get_activity_task(activityArn=arn)
    assert finished(api, execution, 'FAILED', timeout=3)['error'] == 'States.Timeout'
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=job['taskToken'], output='true')


def test_activity_retry_has_new_token_and_missing_activity_can_be_caught(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    machine_arn = machine(api, {'Work': task(arn, HeartbeatSeconds=1, TimeoutSeconds=5,
        Retry=[{'ErrorEquals': ['States.HeartbeatTimeout'], 'IntervalSeconds': 1, 'MaxAttempts': 1}])})['stateMachineArn']
    execution = start(api, machine_arn)
    first = api.get_activity_task(activityArn=arn)
    second = api.get_activity_task(activityArn=arn)
    assert first['taskToken'] != second['taskToken']
    with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_heartbeat(taskToken=first['taskToken'])
    api.send_task_success(taskToken=second['taskToken'], output='"retried"')
    assert json.loads(finished(api, execution)['output']) == 'retried'
    assert [event['type'] for event in history(api, execution)].count('ActivityTimedOut') == 1
    missing = machine(api, {'Work': task(arn + '-missing', Catch=[{'ErrorEquals': ['States.TaskFailed'], 'Next': 'Caught'}]),
        'Caught': {'Type': 'Pass', 'OutputPath': '$.Error', 'End': True}}, name='missing')['stateMachineArn']
    execution = start(api, missing)
    assert json.loads(finished(api, execution)['output']) == 'ActivityDoesNotExist'
    assert any(event['type'] == 'ActivityScheduleFailed' for event in history(api, execution))


def test_activity_claimed_and_queued_work_survive_restart_without_duplicate_claims(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    arn = activity(api)
    machine_arn = machine(api, {'Work': task(arn)})['stateMachineArn']
    first = start(api, machine_arn, 1)
    wait_for_history(api, first, 'ActivityScheduled')
    second = start(api, machine_arn, 2)
    job = api.get_activity_task(activityArn=arn)
    assert json.loads(job['input']) == 1
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    next_job = api.get_activity_task(activityArn=arn)
    assert json.loads(next_job['input']) == 2 and next_job['taskToken'] != job['taskToken']
    api.send_task_success(taskToken=job['taskToken'], output='1')
    api.send_task_success(taskToken=next_job['taskToken'], output='2')
    assert json.loads(finished(api, first)['output']) == 1
    assert json.loads(finished(api, second)['output']) == 2


def test_activity_claim_is_atomic_and_stop_removes_queued_work(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    machine_arn = machine(api, {'Work': task(arn)})['stateMachineArn']
    stopped = start(api, machine_arn, 'stopped')
    wait_for_history(api, stopped, 'ActivityScheduled')
    api.stop_execution(executionArn=stopped)
    execution = start(api, machine_arn, 'live')
    wait_for_history(api, execution, 'ActivityScheduled')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_activity_claim BEFORE INSERT ON stepfunctions_history WHEN json_extract(NEW.document,'$.type')='ActivityStarted' BEGIN SELECT RAISE(ABORT,'activity claim rejected'); END")
    with pytest.raises(ClientError): api.get_activity_task(activityArn=arn)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT submitted FROM stepfunctions_callbacks WHERE task IS NOT NULL').fetchone() == (None,)
        db.execute('DROP TRIGGER reject_activity_claim')
    job = api.get_activity_task(activityArn=arn)
    assert json.loads(job['input']) == 'live'
    api.send_task_success(taskToken=job['taskToken'], output='true')
    finished(api, execution)
    assert [event['type'] for event in history(api, execution)].count('ActivityStarted') == 1


def test_activity_nested_map_order_and_heartbeat_cancellation(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    mapping = {'Type': 'Map', 'MaxConcurrency': 2, 'ItemProcessor': workflow({'Work': task(arn, HeartbeatSeconds=2, TimeoutSeconds=10)}), 'End': True}
    machine_arn = machine(api, {'Together': {'Type': 'Parallel', 'Branches': [workflow({'Each': mapping})], 'End': True}})['stateMachineArn']
    execution = start(api, machine_arn, [1, 2, 3])
    first, second = api.get_activity_task(activityArn=arn), api.get_activity_task(activityArn=arn)
    api.send_task_success(taskToken=second['taskToken'], output='20')
    third = api.get_activity_task(activityArn=arn)
    assert json.loads(third['input']) == 3
    api.send_task_success(taskToken=third['taskToken'], output='30')
    api.send_task_success(taskToken=first['taskToken'], output='10')
    assert json.loads(finished(api, execution)['output']) == [[10, 20, 30]]
    execution = start(api, machine_arn, [1, 2])
    first, second = api.get_activity_task(activityArn=arn), api.get_activity_task(activityArn=arn)
    assert finished(api, execution, 'FAILED', timeout=5)['error'] == 'States.HeartbeatTimeout'
    for job in [first, second]:
        with pytest.raises(ClientError, match='TaskTimedOut'): api.send_task_success(taskToken=job['taskToken'], output='true')


def test_activity_long_poll_times_out_after_sixty_seconds(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    before = time.monotonic()
    response = api.get_activity_task(activityArn=arn)
    assert 59 <= time.monotonic() - before < 66
    assert response.get('taskToken', '') == '' and 'input' not in response


def test_activity_token_cannot_complete_before_worker_claim(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    machine_arn = machine(api, {'Work': task(arn)})['stateMachineArn']
    execution = start(api, machine_arn)
    wait_for_history(api, execution, 'ActivityScheduled')
    with sqlite3.connect(database) as db:
        runtime = json.loads(db.execute('SELECT runtime FROM stepfunctions_executions WHERE arn=?', (execution,)).fetchone()[0])
    for operation in [api.send_task_heartbeat, api.send_task_success, api.send_task_failure]:
        with pytest.raises(ClientError, match='InvalidToken'): operation(taskToken=runtime['token'], **({'output': '{}'} if operation.__name__ == 'send_task_success' else {}))
    job = api.get_activity_task(activityArn=arn)
    api.send_task_success(taskToken=job['taskToken'], output='true')
    assert json.loads(finished(api, execution)['output']) is True


def test_activity_scheduling_at_history_limit_terminates_without_waiting_for_worker(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    arn = activity(api)
    machine_arn = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 60, 'Next': 'Work'}, 'Work': task(arn)})['stateMachineArn']
    execution = start(api, machine_arn)
    wait_for_history(api, execution, 'WaitStateEntered')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        last = db.execute('SELECT MAX(id) FROM stepfunctions_history WHERE execution=?', (execution,)).fetchone()[0]
        db.executemany('INSERT INTO stepfunctions_history(execution,id,document) VALUES(?,?,?)', [
            (execution, i, json.dumps({'id': i, 'previousEventId': i-1, 'type': 'PassStateExited', 'timestamp': 1})) for i in range(last+1, 24997)])
        db.execute("UPDATE stepfunctions_executions SET available=0,runtime=json_set(runtime,'$.waitUntil',0) WHERE arn=?", (execution,))
    emulator(executable=binary)
    assert finished(api, execution, 'FAILED', timeout=3)['error'] == 'States.HistoryLimitExceeded'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM stepfunctions_history').fetchone()[0] == 25000
        assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0


def test_activity_parallel_workers_claim_distinct_jobs_and_deleted_activity_ends_poll(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    arn = activity(api)
    machine_arn = machine(api, {'Work': task(arn)})['stateMachineArn']
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        workers = [pool.submit(api.get_activity_task, activityArn=arn, workerName=str(i)) for i in range(2)]
        time.sleep(.2)
        executions = [start(api, machine_arn, i) for i in range(2)]
        jobs = [worker.result(timeout=5) for worker in workers]
        assert len({job['taskToken'] for job in jobs}) == 2
        assert sorted(json.loads(job['input']) for job in jobs) == [0, 1]
        for job in jobs: api.send_task_success(taskToken=job['taskToken'], output=job['input'])
        assert [json.loads(finished(api, execution)['output']) for execution in executions] == [0, 1]
        pending = pool.submit(api.get_activity_task, activityArn=arn)
        time.sleep(.2)
        api.delete_activity(activityArn=arn)
        with pytest.raises(ClientError, match='ActivityDoesNotExist'): pending.result(timeout=5)


def test_activity_timer_schema_migration_preserves_existing_callback(emulator):
    from test_stepfunctions_callback_sdk import parent
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    child = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}, name='child')['stateMachineArn']
    execution = start(api, parent(api, child), {'preserved': True})
    wait_for_history(api, execution, 'TaskSubmitted')
    child_execution = api.list_executions(stateMachineArn=child)['executions'][0]['executionArn']
    token = json.loads(api.describe_execution(executionArn=child_execution)['input'])['token']
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('ALTER TABLE stepfunctions_callbacks DROP COLUMN timeout_seconds')
    emulator(executable=binary)
    api.send_task_success(taskToken=token, output='{"preserved":true}')
    assert json.loads(finished(api, execution)['output']) == {'preserved': True}
    worker = activity(api)
    workflow_arn = machine(api, {'Work': task(worker, TimeoutSeconds=1)}, name='activity-after-migration')['stateMachineArn']
    execution = start(api, workflow_arn)
    api.get_activity_task(activityArn=worker)
    assert finished(api, execution, 'FAILED', timeout=3)['error'] == 'States.Timeout'

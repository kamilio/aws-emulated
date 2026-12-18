"""Native ECS workers hand off callback tokens before their processes exit."""
import json
import sqlite3
import sys

import pytest
from botocore.exceptions import ClientError

from test_scheduler import wait
from test_sns import client as service
from test_stepfunctions import client, finished, history, machine, start


@pytest.mark.parametrize('integration', ['ecs', 'aws-sdk:ecs'])
@pytest.mark.parametrize('mode', ['success', 'restart', 'retry', 'timeout', 'early'])
def test_native_ecs_callback_after_worker_exit(emulator, tmp_path, mode, integration):
    data = tmp_path / 'tokens.sqlite'
    with sqlite3.connect(data) as db:
        db.execute('CREATE TABLE deliveries(attempt INTEGER PRIMARY KEY, token TEXT, value TEXT)')
    worker = tmp_path / 'worker.py'
    worker.write_text('''import os, sqlite3
with sqlite3.connect('tokens.sqlite') as db:
    db.execute('INSERT INTO deliveries(token,value) VALUES(?,?)',
               (os.environ['TASK_TOKEN'],os.environ['VALUE']))
''')
    images = tmp_path / 'images.json'
    images.write_text(json.dumps({'callback:local': {
        'entryPoint': [sys.executable, str(worker)], 'workingDirectory': str(tmp_path),
    }}))
    process, endpoint, database = emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker')
    api, ecs = client(endpoint), service(endpoint, 'ecs')
    ecs.create_cluster(clusterName='callbacks')
    definition = ecs.register_task_definition(family='callback', networkMode='none',
        containerDefinitions=[{'name': 'worker', 'image': 'callback:local', 'memory': 64}]
    )['taskDefinition']['taskDefinitionArn']
    arn = machine(api, {'Work': {
        'Type': 'Task', 'Resource': f'arn:aws:states:::{integration}:runTask.waitForTaskToken',
        'TimeoutSeconds': 60, 'HeartbeatSeconds': 3 if mode == 'timeout' else 30,
        'Parameters': {'Cluster': 'callbacks', 'TaskDefinition': definition,
            'Overrides': {'ContainerOverrides': [{'Name': 'worker', 'Environment': [
                {'Name': 'TASK_TOKEN', 'Value.$': '$$.Task.Token'},
                {'Name': 'VALUE', 'Value.$': '$.value'},
            ]}]}},
        'Retry': [{'ErrorEquals': ['WorkerFailure'], 'IntervalSeconds': 1, 'MaxAttempts': 1}],
        'ResultSelector': {'answer.$': '$.answer'}, 'ResultPath': '$.result', 'End': True,
    }})['stateMachineArn']
    if mode == 'early':
        with sqlite3.connect(database) as db:
            db.execute('''CREATE TRIGGER hold_submission BEFORE UPDATE OF submitted
                          ON stepfunctions_callbacks BEGIN SELECT RAISE(FAIL,'hold submission'); END''')
    execution = start(api, arn, {'value': 'delivered'})

    def stopped(attempts):
        tasks = ecs.list_tasks(cluster='callbacks', desiredStatus='STOPPED')['taskArns']
        if len(tasks) != attempts:
            return False
        details = ecs.describe_tasks(cluster='callbacks', tasks=tasks)['tasks']
        assert all(task['containers'][0]['exitCode'] == 0 for task in details)
        with sqlite3.connect(data) as db:
            rows = db.execute('SELECT token,value FROM deliveries ORDER BY attempt').fetchall()
        assert len(rows) == attempts
        assert all(len(token) >= 64 and value == 'delivered' for token, value in rows)
        assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
        return rows[-1][0]

    token = wait(lambda: stopped(1))
    if mode == 'timeout':
        assert finished(api, execution, 'FAILED')['error'] == 'States.HeartbeatTimeout'
        with pytest.raises(ClientError, match='TaskTimedOut'):
            api.send_task_success(taskToken=token, output='{}')
        return
    if mode == 'restart':
        process.kill()
        process.wait(timeout=15)
        emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker')
        assert stopped(1) == token
    if mode == 'retry':
        first = token
        api.send_task_failure(taskToken=first, error='WorkerFailure', cause='retry this handoff')
        token = wait(lambda: stopped(2))
        assert token != first
        with pytest.raises(ClientError, match='TaskTimedOut'):
            api.send_task_success(taskToken=first, output='{}')
    api.send_task_heartbeat(taskToken=token)
    api.send_task_success(taskToken=token, output=json.dumps({'answer': 42, 'discarded': True}))
    if mode == 'early':
        assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER hold_submission')
    assert json.loads(finished(api, execution)['output']) == {
        'value': 'delivered', 'result': {'answer': 42},
    }
    with pytest.raises(ClientError, match='TaskTimedOut'):
        api.send_task_heartbeat(taskToken=token)
    events = history(api, execution)
    assert sum(event['type'] == 'TaskSubmitted' for event in events) == (2 if mode == 'retry' else 1)
    assert sum(event['type'] == 'TaskFailed' for event in events) == (mode == 'retry')
    assert sum(event['type'] == 'TaskSucceeded' for event in events) == 1
    assert len(ecs.list_tasks(cluster='callbacks', desiredStatus='STOPPED')['taskArns']) == (
        2 if mode == 'retry' else 1
    )
    assert ecs.list_tasks(cluster='callbacks')['taskArns'] == []


@pytest.mark.parametrize('pattern', ['runTask', 'runTask.sync', 'runTask.waitForTaskToken'])
def test_recovered_ecs_placement_failure(emulator, pattern):
    _, endpoint, database = emulator()
    api = client(endpoint)
    # Replay an HTTP 200 placement failure from the durable ECS response checkpoint.
    with sqlite3.connect(database) as db:
        db.execute('''CREATE TRIGGER placement_failure AFTER INSERT ON stepfunctions_ecs
                      BEGIN UPDATE stepfunctions_ecs SET response=
                      '{"tasks":[],"failures":[{"reason":"RESOURCE:MEMORY"}]}'
                      WHERE id=NEW.id; END''')
    arn = machine(api, {'Work': {
        'Type': 'Task', 'Resource': 'arn:aws:states:::ecs:' + pattern,
        'Parameters': {'TaskDefinition': 'worker'}, 'End': True,
    }})['stateMachineArn']
    execution = start(api, arn)
    if pattern == 'runTask':
        assert json.loads(finished(api, execution)['output']) == {
            'Tasks': [], 'Failures': [{'Reason': 'RESOURCE:MEMORY'}],
        }
    else:
        result = finished(api, execution, 'FAILED')
        assert result['error'] == 'AmazonECS.Unknown'
        assert 'RESOURCE:MEMORY' in result['cause']

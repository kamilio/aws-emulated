"""Native ECS workers hand off callback tokens before their processes exit."""
import json
import sqlite3
import sys

import pytest
from botocore.exceptions import ClientError

from test_scheduler import wait
from test_sns import client as service
from test_stepfunctions import client, finished, history, machine, start


@pytest.mark.parametrize('mode', ['success', 'restart', 'retry'])
def test_native_ecs_callback_after_worker_exit(emulator, tmp_path, mode):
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
    process, endpoint, _ = emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker')
    api, ecs, iam = client(endpoint), service(endpoint, 'ecs'), service(endpoint, 'iam')
    iam.create_role(RoleName='workflows', AssumeRolePolicyDocument=json.dumps({
        'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow',
            'Principal': {'Service': 'states.amazonaws.com'}, 'Action': 'sts:AssumeRole'}],
    }))
    iam.put_role_policy(RoleName='workflows', PolicyName='callback', PolicyDocument=json.dumps({
        'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Resource': '*',
            'Action': ['ecs:RunTask', 'ecs:DescribeTasks', 'ecs:StopTask', 'ecs:TagResource']}],
    }))
    ecs.create_cluster(clusterName='callbacks')
    definition = ecs.register_task_definition(family='callback', networkMode='none',
        containerDefinitions=[{'name': 'worker', 'image': 'callback:local', 'memory': 64}]
    )['taskDefinition']['taskDefinitionArn']
    arn = machine(api, {'Work': {
        'Type': 'Task', 'Resource': 'arn:aws:states:::ecs:runTask.waitForTaskToken',
        'TimeoutSeconds': 60,
        'Parameters': {'Cluster': 'callbacks', 'TaskDefinition': definition,
            'Overrides': {'ContainerOverrides': [{'Name': 'worker', 'Environment': [
                {'Name': 'TASK_TOKEN', 'Value.$': '$$.Task.Token'},
                {'Name': 'VALUE', 'Value.$': '$.value'},
            ]}]}},
        'Retry': [{'ErrorEquals': ['WorkerFailure'], 'IntervalSeconds': 1, 'MaxAttempts': 1}],
        'ResultSelector': {'answer.$': '$.answer'}, 'ResultPath': '$.result', 'End': True,
    }})['stateMachineArn']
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
    if mode == 'restart':
        process.kill()
        process.wait(timeout=15)
        emulator()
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
    assert json.loads(finished(api, execution)['output']) == {
        'value': 'delivered', 'result': {'answer': 42},
    }
    with pytest.raises(ClientError, match='TaskTimedOut'):
        api.send_task_heartbeat(taskToken=token)
    events = history(api, execution)
    assert sum(event['type'] == 'TaskFailed' for event in events) == (mode == 'retry')
    assert sum(event['type'] == 'TaskSucceeded' for event in events) == 1
    assert len(ecs.list_tasks(cluster='callbacks', desiredStatus='STOPPED')['taskArns']) == (
        2 if mode == 'retry' else 1
    )
    assert ecs.list_tasks(cluster='callbacks')['taskArns'] == []

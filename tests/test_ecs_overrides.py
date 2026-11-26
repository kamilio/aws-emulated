import json
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, definition, start


def setup(emulator, monkeypatch):
    monkeypatch.setenv('DOCKER_HOST', 'unix:///unavailable/ecs-override-test.sock')
    process, endpoint, database = start(emulator)
    api = client(endpoint)
    api.create_cluster(clusterName='app')
    task = definition(api, cpu='256', memory='128', containerDefinitions=[{'name': 'web', 'image': 'public.ecr.aws/lambda/python:3.11', 'cpu': 128, 'memory': 64, 'memoryReservation': 32}])
    return process, api, database, task


def test_resource_overrides_snapshot_effective_limits_without_changing_definition(emulator, monkeypatch):
    process, api, database, original = setup(emulator, monkeypatch)
    overrides = {'cpu': '512', 'memory': '256', 'executionRoleArn': '', 'taskRoleArn': ' ', 'containerOverrides': [{'name': 'web', 'cpu': 256, 'memory': 96, 'memoryReservation': 48}]}
    request = dict(cluster='app', taskDefinition='app', clientToken='resource-overrides', overrides=overrides)
    task = api.run_task(**request)['tasks'][0]
    assert task['cpu'] == '512' and task['memory'] == '256'
    assert {k: task['containers'][0][k] for k in ['cpu', 'memory', 'memoryReservation']} == {'cpu': '256', 'memory': '96', 'memoryReservation': '48'}
    assert task['overrides'] == overrides
    with sqlite3.connect(database) as db:
        effective = json.loads(db.execute('SELECT internal FROM ecs_tasks').fetchone()[0])['definition']
        assert effective['cpu'] == '512' and effective['memory'] == '256'
        assert 'taskRoleArn' not in effective and 'executionRoleArn' not in effective
    assert api.describe_task_definition(taskDefinition='app')['taskDefinition'] == original
    process.kill(); process.wait(timeout=15); start(emulator)
    assert api.run_task(**request)['tasks'][0]['taskArn'] == task['taskArn']
    assert api.describe_task_definition(taskDefinition='app')['taskDefinition'] == original
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone()[0] == 1


@pytest.mark.parametrize('overrides', [
    {'cpu': ''}, {'memory': ''}, {'cpu': 'not-a-number'}, {'memory': '0'},
    {'containerOverrides': [{'name': 'web', 'memoryReservation': 65}]},
    {'containerOverrides': [{'name': 'web', 'memoryReservation': -1}]},
    {'containerOverrides': [{'name': 'web', 'memory': 129}]},
    {'containerOverrides': [{'name': 'web', 'cpu': 257}]},
    {'cpu': '128', 'containerOverrides': [{'name': 'web', 'cpu': 256}]},
])
def test_invalid_override_limits_are_rejected_before_admission(emulator, monkeypatch, overrides):
    _, api, database, original = setup(emulator, monkeypatch)
    with pytest.raises(ClientError) as caught:
        api.run_task(cluster='app', taskDefinition='app', overrides=overrides)
    assert caught.value.response['Error']['Code'] == 'InvalidParameterException'
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone()[0] == 0
    assert api.describe_task_definition(taskDefinition='app')['taskDefinition'] == original


def test_overrides_validate_the_effective_fargate_size(emulator, monkeypatch):
    _, api, database, _ = setup(emulator, monkeypatch)
    definition(api, family='fargate', networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'])
    with pytest.raises(ClientError) as caught:
        api.run_task(cluster='app', taskDefinition='fargate', launchType='FARGATE', overrides={'cpu': '512', 'memory': '512'})
    assert caught.value.response['Error']['Code'] == 'InvalidParameterException'
    assert 'Fargate' in caught.value.response['Error']['Message']
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone()[0] == 0


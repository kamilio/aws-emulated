"""RunTask replay lifetime and responses using installed Python workers."""
import json
import os
import sqlite3
import sys
import time

import pytest
from botocore.exceptions import ClientError

from test_ecs import client


@pytest.fixture
def replay(emulator, tmp_path):
    images = tmp_path / 'images.json'
    images.write_text(json.dumps({'worker:local': {
        'entryPoint': [sys.executable, '-c', 'print("completed")'],
        'workingDirectory': str(tmp_path),
    }}))
    _, endpoint, database = emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker',
        executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    api = client(endpoint)
    api.create_cluster(clusterName='app')
    api.register_task_definition(family='worker', networkMode='none',
        containerDefinitions=[{'name': 'worker', 'image': 'worker:local', 'memory': 64}])
    return api, database


def completed(api, tasks, cluster='app'):
    arns = [task['taskArn'] for task in tasks]
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        values = api.describe_tasks(cluster=cluster, tasks=arns)['tasks']
        if len(values) == len(arns) and all(task['lastStatus'] == 'STOPPED' for task in values):
            assert all(container['exitCode'] == 0 for task in values for container in task['containers'])
            return arns
        time.sleep(.05)
    raise AssertionError('Python workers did not complete')


def test_stopped_replay_is_sparse(replay):
    api, _ = replay
    request = dict(cluster='app', taskDefinition='worker', clientToken='sparse', count=2)
    arns = completed(api, api.run_task(**request)['tasks'])
    result = api.run_task(**request)
    assert result['failures'] == []
    assert result['tasks'] == [
        {'taskArn': arn, 'lastStatus': 'STOPPED', 'desiredStatus': 'STOPPED'} for arn in arns]


@pytest.mark.parametrize('expiry', ['last-stopped', '24-hours'])
def test_token_expires_at_earlier_of_day_or_hour_after_stop(replay, expiry):
    api, database = replay
    request = dict(cluster='app', taskDefinition='worker', clientToken='expiry')
    arns = completed(api, api.run_task(**request)['tasks'])
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ecs_tasks SET document=json_set(document,'$.stoppedAt',?) WHERE arn=?",
                   (time.time() - (3700 if expiry == 'last-stopped' else 60), arns[0]))
        if expiry == '24-hours':
            db.execute('UPDATE ecs_requests SET expires=? WHERE token=?', (time.time() - 60, 'expiry'))
    # A different request is accepted once the previous token has expired.
    replacement = api.run_task(**{**request, 'count': 2})['tasks']
    new_arns = completed(api, replacement)
    assert len(new_arns) == 2
    assert set(new_arns).isdisjoint(arns)
    assert [task['taskArn'] for task in api.run_task(**{**request, 'count': 2})['tasks']] == new_arns


def test_multi_task_expiry_uses_last_stopped_task(replay):
    api, database = replay
    request = dict(cluster='app', taskDefinition='worker', clientToken='staggered', count=2)
    arns = completed(api, api.run_task(**request)['tasks'])
    with sqlite3.connect(database) as db:
        db.executemany("UPDATE ecs_tasks SET document=json_set(document,'$.stoppedAt',?) WHERE arn=?",
                       [(time.time() - 7200, arns[0]), (time.time() - 60, arns[1])])
    assert [task['taskArn'] for task in api.run_task(**request)['tasks']] == arns
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ecs_tasks SET document=json_set(document,'$.stoppedAt',?) WHERE arn=?",
                   (time.time() - 3700, arns[1]))
    replacement = completed(api, api.run_task(**request)['tasks'])
    assert set(replacement).isdisjoint(arns)


def test_conflict_identifies_original_tasks(replay):
    api, database = replay
    request = dict(cluster='app', taskDefinition='worker', clientToken='conflict', count=2)
    arns = completed(api, api.run_task(**request)['tasks'])
    with pytest.raises(ClientError) as error:
        api.run_task(**{**request, 'count': 1})
    assert error.value.response['Error']['Code'] == 'ConflictException'
    assert set(error.value.response['resourceIds']) == set(arns)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone()[0] == 2


def test_same_token_is_independent_between_clusters(replay):
    api, _ = replay
    api.create_cluster(clusterName='other')
    request = dict(taskDefinition='worker', clientToken='shared')
    first = completed(api, api.run_task(cluster='app', **request)['tasks'])
    second = completed(api, api.run_task(cluster='other', count=2, **request)['tasks'], 'other')
    assert set(first).isdisjoint(second)
    assert [task['taskArn'] for task in api.run_task(cluster='app', **request)['tasks']] == first
    assert [task['taskArn'] for task in api.run_task(cluster='other', count=2, **request)['tasks']] == second


@pytest.mark.parametrize('token', ['with space', 'with\ttab', 'with\nnewline', '非ASCII'])
def test_invalid_tokens_do_not_start_workers(replay, token):
    api, database = replay
    with pytest.raises(ClientError) as error:
        api.run_task(cluster='app', taskDefinition='worker', clientToken=token)
    assert error.value.response['Error']['Code'] == 'InvalidParameterException'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_tasks').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM ecs_requests').fetchone()[0] == 0

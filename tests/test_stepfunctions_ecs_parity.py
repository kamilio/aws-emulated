"""Boto3 workflows running bounded native processes against synthetic local data."""
import json
import sqlite3
import sys

import pytest

from test_scheduler import wait
from test_sns import client as service
from test_stepfunctions import client, finished, history, machine, start, wait_for_history


@pytest.fixture
def cleanup(emulator, tmp_path):
    data = tmp_path / 'records.sqlite'
    with sqlite3.connect(data) as db:
        db.executescript('''CREATE TABLE records(id INTEGER PRIMARY KEY, expires INTEGER);
            INSERT INTO records VALUES(1,99),(2,100),(3,101);
            CREATE TABLE attempts(id INTEGER PRIMARY KEY);''')
    worker = tmp_path / 'cleanup.py'
    worker.write_text('''import os, sqlite3, sys, time
with sqlite3.connect(sys.argv[1]) as db:
    db.execute('BEGIN IMMEDIATE')
    attempt = db.execute('SELECT count(*)+1 FROM attempts').fetchone()[0]
    db.execute('INSERT INTO attempts VALUES(?)', (attempt,))
    if os.environ['MODE'] != 'wait':
        db.execute('DELETE FROM records WHERE expires <= ?', (int(os.environ['CUTOFF']),))
if os.environ['MODE'] == 'wait':
    time.sleep(60)
sys.exit(17 if os.environ['MODE'] == 'retry' and attempt == 1 else 0)
''')
    images = tmp_path / 'images.json'
    images.write_text(json.dumps({'cleanup:local': {
        'entryPoint': [sys.executable, str(worker)], 'workingDirectory': str(tmp_path),
    }}))
    _, endpoint, database = emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker')
    ecs, api = service(endpoint, 'ecs'), client(endpoint)
    ecs.create_cluster(clusterName='cleanup')
    definition = ecs.register_task_definition(family='cleanup', networkMode='none',
        containerDefinitions=[{'name': 'worker', 'image': 'cleanup:local', 'memory': 64,
            'command': [str(data)], 'stopTimeout': 1,
            'environment': [{'name': 'CUTOFF', 'value': '0'}, {'name': 'MODE', 'value': 'success'}]}]
    )['taskDefinition']['taskDefinitionArn']
    state = {'Type': 'Task', 'Resource': 'arn:aws:states:::ecs:runTask.sync',
        'TimeoutSeconds': 15, 'Parameters': {'Cluster': 'cleanup', 'TaskDefinition': definition,
            'Overrides': {'ContainerOverrides': [{}, {'Name': 'worker', 'Environment': [
                {'Name': 'CUTOFF', 'Value': '100'}, {'Name': 'MODE', 'Value.$': '$.mode'}]}]}},
        'End': True}
    return api, ecs, state, data, database


@pytest.mark.parametrize('mode', ['success', 'retry'])
def test_empty_override_and_environment_merge_complete_cleanup(cleanup, mode):
    api, ecs, state, data, database = cleanup
    state['Retry'] = [{'ErrorEquals': ['States.TaskFailed'], 'IntervalSeconds': 1, 'MaxAttempts': 1}]
    arn = machine(api, {'Cleanup': state})['stateMachineArn']
    execution = start(api, arn, {'mode': mode})
    output = json.loads(finished(api, execution, timeout=20)['output'])
    assert output['LastStatus'] == 'STOPPED'
    assert output['Containers'][0]['ExitCode'] == 0
    expected = 2 if mode == 'retry' else 1
    events = history(api, execution)
    assert sum(e['type'] == 'TaskSubmitted' for e in events) == expected
    assert sum(e['type'] == 'TaskFailed' for e in events) == expected - 1
    with sqlite3.connect(data) as db:
        assert db.execute('SELECT * FROM records').fetchall() == [(3, 101)]
        assert db.execute('SELECT count(*) FROM attempts').fetchone()[0] == expected
    assert len(ecs.list_tasks(cluster='cleanup', desiredStatus='STOPPED')['taskArns']) == expected
    assert ecs.list_tasks(cluster='cleanup')['taskArns'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM stepfunctions_ecs').fetchone()[0] == 0


@pytest.mark.parametrize('cancel', ['timeout', 'abort'])
def test_native_cancellation_stops_owned_process_only(cleanup, cancel):
    api, ecs, state, data, database = cleanup
    unrelated = ecs.run_task(cluster='cleanup', taskDefinition='cleanup', overrides={
        'containerOverrides': [{'name': 'worker', 'environment': [{'name': 'MODE', 'value': 'wait'}]}]
    })['tasks'][0]['taskArn']
    if cancel == 'timeout':
        state['TimeoutSeconds'] = 2
    arn = machine(api, {'Cleanup': state})['stateMachineArn']
    execution = start(api, arn, {'mode': 'wait'})
    wait_for_history(api, execution, 'TaskSubmitted')
    owned = next(task for task in ecs.list_tasks(cluster='cleanup')['taskArns'] if task != unrelated)
    if cancel == 'abort':
        api.stop_execution(executionArn=execution, error='CleanupCancelled')
    result = finished(api, execution, 'ABORTED' if cancel == 'abort' else 'FAILED')
    assert result['error'] == ('CleanupCancelled' if cancel == 'abort' else 'States.Timeout')
    wait(lambda: ecs.describe_tasks(cluster='cleanup', tasks=[owned])['tasks'][0]['lastStatus'] == 'STOPPED')
    assert ecs.describe_tasks(cluster='cleanup', tasks=[unrelated])['tasks'][0]['desiredStatus'] == 'RUNNING'
    with sqlite3.connect(data) as db:
        assert db.execute('SELECT count(*) FROM records').fetchone()[0] == 3
    ecs.stop_task(cluster='cleanup', task=unrelated)


@pytest.mark.parametrize('override', [
    {'Name': 'absent', 'Command': ['unexpected']},
    {'Name': 'worker', 'Environment': [{'Name': 'OVERSIZED', 'Value': 'x' * 8192}]},
])
@pytest.mark.parametrize('pattern', ['sync', 'waitForTaskToken'])
def test_invalid_overrides_fail_before_admission_and_are_catchable(cleanup, override, pattern):
    api, ecs, state, data, _ = cleanup
    state['Resource'] = 'arn:aws:states:::ecs:runTask.' + pattern
    state['Parameters']['Overrides']['ContainerOverrides'] = [override]
    state.pop('End')
    state['Next'] = 'Caught'
    state['Catch'] = [{'ErrorEquals': ['AmazonECS.InvalidParameterException'], 'Next': 'Caught'}]
    arn = machine(api, {'Cleanup': state, 'Caught': {'Type': 'Pass', 'End': True}})['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output['Error'] == 'AmazonECS.InvalidParameterException'
    assert ecs.list_tasks(cluster='cleanup')['taskArns'] == []
    assert ecs.list_tasks(cluster='cleanup', desiredStatus='STOPPED')['taskArns'] == []
    with sqlite3.connect(data) as db:
        assert db.execute('SELECT count(*) FROM attempts').fetchone()[0] == 0

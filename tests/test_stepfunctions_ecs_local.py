"""Scheduled cleanup executes installed processes without Docker or a guest VM."""
import json
import sqlite3
import sys

import pytest

from test_scheduler import config, execution_role, wait
from test_sns import client as service
from test_stepfunctions import client, finished, history, machine


@pytest.mark.parametrize("target", ["templated", "universal"])
def test_scheduled_cleanup_retries_committed_batch_after_restart(emulator, tmp_path, target):
    data = tmp_path / 'cleanup.sqlite'
    with sqlite3.connect(data) as db:
        db.executescript('''
            CREATE TABLE records(id INTEGER PRIMARY KEY, expires INTEGER);
            INSERT INTO records VALUES(1,99),(2,99),(3,99),(4,100),(5,101),(6,NULL);
            CREATE TABLE effects(id INTEGER PRIMARY KEY);
            CREATE TABLE batches(attempt INTEGER PRIMARY KEY, removed INTEGER NOT NULL);
        ''')
    script = tmp_path / 'cleanup.py'
    script.write_text('''import json, os, sqlite3, sys
with sqlite3.connect('cleanup.sqlite') as db:
    db.execute('BEGIN IMMEDIATE')
    rows = db.execute('SELECT id FROM records WHERE expires<=? ORDER BY expires,id LIMIT 2',
                      (int(os.environ['CUTOFF']),)).fetchall()
    db.executemany('INSERT INTO effects VALUES(?)', rows)
    db.executemany('DELETE FROM records WHERE id=?', rows)
    attempt = db.execute('SELECT coalesce(max(attempt),0)+1 FROM batches').fetchone()[0]
    db.execute('INSERT INTO batches VALUES(?,?)', (attempt,len(rows)))
print(json.dumps({'attempt':attempt,'removed':len(rows)}))
# The effect committed before this failure; a retry must resume the bounded job.
sys.exit(75 if attempt == 1 else 0)
''')
    images = tmp_path / 'images.json'
    images.write_text(json.dumps({'cleanup:local': {
        'entryPoint': [sys.executable, str(script)], 'workingDirectory': str(tmp_path),
    }}))
    process, endpoint, _ = emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker')
    ecs, scheduler, iam = [service(endpoint, name) for name in ['ecs', 'scheduler', 'iam']]
    api = client(endpoint)
    execution_role(endpoint)
    iam.create_role(RoleName='workflows', AssumeRolePolicyDocument=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow',
        'Principal':{'Service':'states.amazonaws.com'}, 'Action':'sts:AssumeRole'}],
    }))
    iam.put_role_policy(RoleName='workflows', PolicyName='cleanup', PolicyDocument=json.dumps({
        'Version':'2012-10-17', 'Statement':[{'Effect':'Allow', 'Resource':'*',
        'Action':['ecs:RunTask','ecs:DescribeTasks','ecs:StopTask','ecs:TagResource']}],
    }))
    ecs.create_cluster(clusterName='cleanup')
    definition = ecs.register_task_definition(family='cleanup', networkMode='none',
        containerDefinitions=[{'name':'worker','image':'cleanup:local','memory':64,'stopTimeout':1}]
    )['taskDefinition']['taskDefinitionArn']
    arn = machine(api, {'Cleanup': {
        'Type':'Task', 'Resource':'arn:aws:states:::ecs:runTask.sync', 'TimeoutSeconds':60,
        'Parameters':{'Cluster':'cleanup', 'TaskDefinition':definition,
            'Overrides':{'ContainerOverrides':[{'Name':'worker',
                'Environment':[{'Name':'CUTOFF','Value.$':'$.cutoff'}]}]}},
        'Retry':[{'ErrorEquals':['States.TaskFailed'], 'IntervalSeconds':5, 'MaxAttempts':1}],
        'End':True,
    }}, name='bounded-cleanup')['stateMachineArn']
    schedule = config('bounded-cleanup', target=arn)
    schedule['Target']['Input'] = json.dumps({'cutoff':'100'})
    if target == 'universal':
        schedule['Target']['Arn'] = 'arn:aws:scheduler:::aws-sdk:sfn:startExecution'
        schedule['Target']['Input'] = json.dumps({'StateMachineArn':arn, 'Input':schedule['Target']['Input']})
    scheduler.create_schedule(**schedule)
    execution = wait(lambda: api.list_executions(stateMachineArn=arn)['executions'])[0]['executionArn']
    wait(lambda: any(event['type']=='TaskFailed' for event in history(api, execution)))
    with sqlite3.connect(data) as db:
        assert db.execute('SELECT * FROM batches').fetchall() == [(1,2)]
        assert db.execute('SELECT id FROM effects ORDER BY id').fetchall() == [(1,),(2,)]
    # Restart while the durable retry is waiting, after the failed task committed its work.
    process.kill(); process.wait(timeout=15); emulator()
    result = finished(api, execution, timeout=30)
    output = json.loads(result['output'])
    assert output['LastStatus'] == 'STOPPED' and output['Containers'][0]['ExitCode'] == 0
    events = history(api, execution)
    assert sum(event['type']=='TaskFailed' for event in events) == 1
    assert sum(event['type']=='TaskSubmitted' for event in events) == 2
    assert len(api.list_executions(stateMachineArn=arn)['executions']) == 1
    tasks = ecs.list_tasks(cluster='cleanup', desiredStatus='STOPPED')['taskArns']
    assert len(tasks) == 2
    stopped = ecs.describe_tasks(cluster='cleanup', tasks=tasks)['tasks']
    assert sorted(task['containers'][0]['exitCode'] for task in stopped) == [0,75]
    with sqlite3.connect(data) as db:
        assert db.execute('SELECT * FROM batches ORDER BY attempt').fetchall() == [(1,2),(2,2)]
        assert db.execute('SELECT id FROM effects ORDER BY id').fetchall() == [(1,),(2,),(3,),(4,)]
        assert db.execute('SELECT * FROM records ORDER BY id').fetchall() == [(5,101),(6,None)]
    assert ecs.list_tasks(cluster='cleanup')['taskArns'] == []

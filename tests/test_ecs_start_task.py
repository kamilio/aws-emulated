"""StartTask executes installed local programs on synthetic placement targets."""
import json
import sqlite3
import sys
import time

import pytest

from test_ecs import client
from test_ecs_instances import error, register


def setup(emulator, tmp_path, *, delay=0.1):
    script = tmp_path / 'task.py'
    script.write_text('import os,time\nfrom pathlib import Path\nPath(os.environ["OUTPUT"]).write_text(os.environ.get("VALUE","default"))\ntime.sleep(float(os.environ["DELAY"]))\n')
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({'task:local': {'entryPoint': [sys.executable, str(script)], 'workingDirectory': str(tmp_path)}}))
    process, endpoint, database = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker')
    api = client(endpoint); api.create_cluster(clusterName='default')
    output = tmp_path / 'output'
    td = api.register_task_definition(family='explicit-placement', networkMode='host',
        tags=[{'key':'source','value':'definition'}],
        containerDefinitions=[{'name':'task','image':'task:local',
            'environment':[{'name':'OUTPUT','value':str(output)}, {'name':'DELAY','value':str(delay)}]}])['taskDefinition']['taskDefinitionArn']
    return process, endpoint, database, api, td, output, manifest


def wait(api, tasks, status='STOPPED'):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        rows = api.describe_tasks(tasks=tasks, include=['TAGS'])['tasks']
        if len(rows) == len(tasks) and all(r['lastStatus'] == status for r in rows): return rows
        time.sleep(.05)
    raise AssertionError(f'Tasks did not reach {status}: {rows}')


def test_start_task_executes_overrides_tags_defaults_and_persists(emulator, tmp_path):
    process, endpoint, _, api, td, output, manifest = setup(emulator, tmp_path)
    target = register(api)['containerInstanceArn']
    # Explicit placement does not inherit the cluster's Fargate strategy.
    api.put_cluster_capacity_providers(cluster='default', capacityProviders=['FARGATE'],
        defaultCapacityProviderStrategy=[{'capacityProvider':'FARGATE','weight':1}])
    response = api.start_task(taskDefinition=td, containerInstances=[target.rsplit('/',1)[1]],
        startedBy='local-job', group='batch:cleanup', referenceId='job-17', propagateTags='TASK_DEFINITION',
        enableECSManagedTags=True, tags=[{'key':'request','value':'test'}],
        overrides={'containerOverrides':[{'name':'task','environment':[{'name':'VALUE','value':'overridden'}]}]})
    assert response['failures'] == [] and len(response['tasks']) == 1
    task = response['tasks'][0]; tid = task['taskArn']
    assert task['launchType'] == 'EC2' and task['containerInstanceArn'] == target
    assert task['startedBy'] == 'local-job' and task['group'] == 'batch:cleanup'
    assert 'capacityProviderName' not in task
    final = wait(api,[tid])[0]
    assert final['containers'][0]['exitCode'] == 0 and output.read_text() == 'overridden'
    assert {t['key']:t['value'] for t in final['tags']} == {'source':'definition','request':'test','aws:ecs:clusterName':'default'}
    assert api.list_tasks(containerInstance=target,desiredStatus='STOPPED')['taskArns'] == [tid]
    assert api.list_tasks(containerInstance=target.rsplit('/',1)[1],desiredStatus='STOPPED')['taskArns'] == [tid]
    process.terminate(); process.wait(timeout=15)
    emulator('--ecs-local',str(manifest),'--docker','/nonexistent/docker')
    assert api.describe_tasks(tasks=[tid])['tasks'][0]['containerInstanceArn'] == target


def test_start_task_partial_failures_counts_and_stop(emulator,tmp_path):
    _, endpoint, database, api, td, _, _ = setup(emulator,tmp_path,delay=30)
    targets = [register(api)['containerInstanceArn'] for _ in range(5)]
    api.update_container_instances_state(containerInstances=[targets[1]],status='DRAINING')
    api.deregister_container_instance(containerInstance=targets[2])
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ecs_container_instances SET document=json_set(document,'$.agentConnected',json('false')) WHERE arn=?",[targets[3]])
    response = api.start_task(taskDefinition=td,containerInstances=targets+['missing'])
    assert {f['reason'] for f in response['failures']} == {'DRAINING','INACTIVE','AGENT','MISSING'}
    assert {t['containerInstanceArn'] for t in response['tasks']} == {targets[0],targets[4]}
    tids = [t['taskArn'] for t in response['tasks']]
    admitted = api.describe_container_instances(containerInstances=[targets[0],targets[4]])['containerInstances']
    assert all(d['runningTasksCount'] + d['pendingTasksCount'] == 1 for d in admitted)
    wait(api,tids,'RUNNING')
    docs = api.describe_container_instances(containerInstances=[targets[0],targets[4]])['containerInstances']
    assert all(d['runningTasksCount']==1 and d['pendingTasksCount']==0 for d in docs)
    error('ClientException',api.deregister_container_instance,containerInstance=targets[0])
    api.update_container_instances_state(containerInstances=[targets[0]],status='DRAINING')
    rejected=api.start_task(taskDefinition=td,containerInstances=[targets[0]])
    assert rejected['tasks']==[] and rejected['failures']==[{'arn':targets[0],'reason':'DRAINING'}]
    assert all(t['lastStatus']=='RUNNING' for t in api.describe_tasks(tasks=tids)['tasks'])
    for target in [targets[0],targets[4]]:
        expected = next(t['taskArn'] for t in response['tasks'] if t['containerInstanceArn']==target)
        assert api.list_tasks(containerInstance=target)['taskArns']==[expected]
    for tid in tids: api.stop_task(task=tid,reason='test complete')
    wait(api,tids)
    assert all(d['runningTasksCount']==0 for d in api.describe_container_instances(containerInstances=targets)['containerInstances'])
    api.deregister_container_instance(containerInstance=targets[0])


def test_start_task_invalid_targets_and_request_validation(emulator,tmp_path):
    _, endpoint, _, api, td, output, _ = setup(emulator,tmp_path)
    target = register(api)['containerInstanceArn']
    for refs in [[],[target,target],[target,target.rsplit('/',1)[1]],['missing']*11]:
        error('InvalidParameterException',api.start_task,taskDefinition=td,containerInstances=refs)
    error('ClientException',api.start_task,taskDefinition='missing:1',containerInstances=[target])
    api.create_cluster(clusterName='other')
    response = api.start_task(cluster='other',taskDefinition=td,containerInstances=[target])
    assert response['tasks']==[] and response['failures']==[{'arn':target,'reason':'MISSING'}]
    response = api.start_task(taskDefinition=td,containerInstances=['missing'])
    assert response['tasks']==[] and response['failures']==[{'arn':'missing','reason':'MISSING'}]
    assert not output.exists() and api.list_tasks()['taskArns']==[]
    other=client(endpoint,account='222222222222'); other.create_cluster(clusterName='default')
    other_td=other.register_task_definition(family='other',networkMode='host',containerDefinitions=[{'name':'task','image':'task:local'}])['taskDefinition']['taskDefinitionArn']
    assert other.start_task(taskDefinition=other_td,containerInstances=[target])['failures']==[{'arn':target,'reason':'MISSING'}]
    api.deregister_task_definition(taskDefinition=td)
    error('InvalidParameterException',api.start_task,taskDefinition=td,containerInstances=[target])


def test_start_task_failure_is_reported_by_existing_runtime(emulator,tmp_path):
    _, _, _, api, td, output, _ = setup(emulator,tmp_path)
    target=register(api)['containerInstanceArn']
    task=api.start_task(taskDefinition=td,containerInstances=[target],
        overrides={'containerOverrides':[{'name':'task','command':['unexpected-argument'], 'environment':[{'name':'DELAY','value':'invalid'}]}]})['tasks'][0]
    final=wait(api,[task['taskArn']])[0]
    assert final['containers'][0]['exitCode'] != 0
    assert final['containerInstanceArn']==target and output.exists()


def test_agent_update_preserves_running_native_task(emulator, tmp_path):
    _, _, _, api, definition, output, _ = setup(emulator, tmp_path, delay=30)
    instance = register(api, versionInfo={'agentVersion': '1.75.0'})['containerInstanceArn']
    task = api.start_task(taskDefinition=definition, containerInstances=[instance])['tasks'][0]['taskArn']
    before = wait(api, [task], 'RUNNING')[0]
    try:
        api.update_container_agent(containerInstance=instance)
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            doc = api.describe_container_instances(containerInstances=[instance])['containerInstances'][0]
            assert doc['runningTasksCount'] == 1
            if doc['agentUpdateStatus'] == 'UPDATED':
                break
            time.sleep(0.2)
        assert doc['agentUpdateStatus'] == 'UPDATED'
        after = api.describe_tasks(tasks=[task])['tasks'][0]
        assert after['lastStatus'] == 'RUNNING' and after['startedAt'] == before['startedAt']
        assert output.read_text() == 'default'
    finally:
        api.stop_task(task=task)
        wait(api, [task])

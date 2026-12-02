"""Task protection controls real service scale-in and survives process recovery."""
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError

from test_ecs import client, definition, start
from test_ecs_runtime import runtime, docker, empty, wait
from test_ecs_health import container, native
from test_ecs_services import service, describe, settled
from test_ecs_service_runtime import running
from test_ecs_logs import until

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires the local ECS container test runtime')


def workers(runtime, count=2):
    _, endpoint, _, _ = runtime
    api = client(endpoint)
    api.create_cluster(clusterName='app')
    definition(api, containerDefinitions=[container()])
    service(api, desiredCount=count)
    settled(api)
    return api, running(api)


def protect(api, tasks, enabled=True, **kwargs):
    return api.update_task_protection(cluster='app', tasks=[t['taskArn'] for t in tasks], protectionEnabled=enabled, **kwargs)


def protection(api, tasks=None):
    return api.get_task_protection(cluster='app', **({'tasks':[t['taskArn'] for t in tasks]} if tasks is not None else {}))


def finish(api, owner):
    api.delete_service(cluster='app', service='web', force=True)
    settled(api, inactive=True)
    empty(owner)


def test_api_expiration_renewal_deduplication_scope_rollback_and_restart(runtime, emulator):
    process, endpoint, database, owner = runtime
    api, tasks = workers(runtime)
    assert len(protection(api)['protectedTasks']) == 2
    assert all(not value['protectionEnabled'] and 'expirationDate' not in value for value in protection(api)['protectedTasks'])
    started = time.time()
    result = protect(api, tasks)
    assert result['failures'] == []
    assert protection(api,tasks)['protectedTasks'] == result['protectedTasks']
    assert all(started+7199 <= value['expirationDate'].timestamp() <= time.time()+7201 for value in result['protectedTasks'])
    first = tasks[0]['taskArn']
    renewed = api.update_task_protection(cluster='app', tasks=[first, first.rsplit('/',1)[1]], protectionEnabled=True, expiresInMinutes=2880)
    assert len(renewed['protectedTasks']) == 1
    assert renewed['protectedTasks'][0]['expirationDate'].timestamp() > started+172799
    before = protection(api, tasks)['protectedTasks']
    for expiry in [0, -1, 2881]:
        with pytest.raises(ClientError): protect(api, tasks, expiresInMinutes=expiry)
    for changes in [{'protectionEnabled':'true'}, {'tasks':[first]*11}, {'protectionEnabled':None}, {'expiresInMinutes':1.5}]:
        body = dict(cluster='app',tasks=[first],protectionEnabled=True)
        body.update(changes)
        response = requests.post(endpoint, headers={'x-amz-target':'AmazonEC2ContainerServiceV20141113.UpdateTaskProtection'}, json=body, timeout=5)
        assert response.status_code == 400
    for foreign in [first.replace(':000000000000:', ':111111111111:'), first.replace(':us-east-1:', ':eu-west-1:'), first.replace('arn:aws:', 'arn:aws-cn:'), first.replace('/app/', '/other/')]:
        with pytest.raises(ClientError): api.update_task_protection(cluster='app', tasks=[first,foreign], protectionEnabled=False)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_protection BEFORE UPDATE OF internal ON ecs_tasks WHEN NEW.arn='"+tasks[1]['taskArn']+"' BEGIN SELECT RAISE(ABORT,'injected protection write failure'); END")
    with pytest.raises(ClientError): protect(api, tasks, False)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_protection')
    assert protection(api, tasks)['protectedTasks'] == before
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        other.create_cluster(clusterName='app')
        assert other.get_task_protection(cluster='app')['protectedTasks'] == []
        with pytest.raises(ClientError): other.get_task_protection(cluster='app', tasks=[first])
    process.kill(); process.wait(timeout=15); start(emulator)
    assert protection(api, tasks)['protectedTasks'] == before
    assert {t['taskArn']:native(t) for t in running(api)} == {t['taskArn']:native(t) for t in tasks}
    cleared = protect(api, tasks, False)
    assert all(not value['protectionEnabled'] and 'expirationDate' not in value for value in cleared['protectedTasks'])
    finish(api, owner)


def test_standalone_tasks_cannot_spoof_service_ownership_and_batches_report_failures(runtime):
    _, _, _, owner = runtime
    api, tasks = workers(runtime, 1)
    current = describe(api)
    standalone = api.run_task(cluster='app', taskDefinition='app', group='service:web', startedBy=current['deployments'][0]['id'])['tasks'][0]
    wait(api, standalone['taskArn'], 'RUNNING')
    missing = '0'*32
    result = api.update_task_protection(cluster='app',tasks=[tasks[0]['taskArn'],standalone['taskArn'],missing],protectionEnabled=True)
    assert len(result['protectedTasks']) == 1
    assert [value['reason'] for value in result['failures']] == ['TASK_NOT_VALID','MISSING']
    assert result['failures'][1]['arn'] == 'arn:aws:ecs:us-east-1:000000000000:task/'+missing
    read = protection(api, [standalone])
    assert read['failures'] == [{'arn':standalone['taskArn'],'reason':'TASK_NOT_VALID'}]
    assert len(protection(api)['protectedTasks']) == 1
    api.stop_task(cluster='app',task=standalone['taskArn']);wait(api,standalone['taskArn'],'STOPPED')
    finish(api, owner)


def test_scale_in_keeps_protected_tasks_across_restart_and_release(runtime, emulator):
    process, _, _, owner = runtime
    api, tasks = workers(runtime)
    kept = tasks[0]
    protect(api, [kept])
    api.update_service(cluster='app', service='web', desiredCount=1)
    settled(api)
    assert [t['taskArn'] for t in running(api)] == [kept['taskArn']]
    api.update_service(cluster='app', service='web', desiredCount=0)
    process.kill(); process.wait(timeout=15); start(emulator)
    until(lambda: describe(api)['deployments'][0]['rolloutState']=='IN_PROGRESS')
    assert native(wait(api,kept['taskArn'],'RUNNING')) == native(kept)
    assert describe(api)['desiredCount'] == 0
    protect(api,[kept],False)
    settled(api);empty(owner)
    finish(api,owner)


def test_real_expiration_unblocks_rolling_deployment_after_restart(runtime, emulator):
    process, _, _, owner = runtime
    api, tasks = workers(runtime,1)
    original = tasks[0]
    expiration = protect(api,tasks,expiresInMinutes=1)['protectedTasks'][0]['expirationDate'].timestamp()
    definition(api,containerDefinitions=[container(command=['import time;time.sleep(600)'],healthCheck={'command':['CMD','python3','-c','pass'],'interval':5,'timeout':2,'retries':1})])
    api.update_service(cluster='app',service='web',taskDefinition='app')
    until(lambda: len(running(api))==2 and all(t['healthStatus']=='HEALTHY' for t in running(api)),timeout=40)
    assert describe(api)['deployments'][0]['rolloutState'] == 'IN_PROGRESS'
    replacement = next(t for t in running(api) if t['taskArn'] != original['taskArn'])
    process.kill();process.wait(timeout=15);start(emulator)
    assert protection(api,[original])['protectedTasks'][0]['expirationDate'].timestamp() == expiration
    assert native(wait(api,original['taskArn'],'RUNNING')) == native(original)
    until(lambda: not protection(api,[original])['protectedTasks'][0]['protectionEnabled'],timeout=75)
    assert time.time() >= expiration
    settled(api)
    assert [t['taskArn'] for t in running(api)] == [replacement['taskArn']]
    assert wait(api,original['taskArn'],'STOPPED')['stopCode'] == 'ServiceSchedulerInitiated'
    finish(api,owner)


def test_persisted_scheduler_stop_rechecks_new_protection(runtime, emulator):
    process, _, database, owner = runtime
    api, tasks = workers(runtime,1)
    task = tasks[0]
    protect(api,tasks)
    process.kill();process.wait(timeout=15)
    # Replay an intent selected before the protection write, as after a crash between phases.
    with sqlite3.connect(database) as db:
        document, internal = map(json.loads,db.execute('SELECT document,internal FROM ecs_services').fetchone())
        document['desiredCount']=0
        internal['pending']={'action':'StopTask','request':{'cluster':document['clusterArn'],'task':task['taskArn'],'reason':'Scaling activity initiated by (deployment stale)'}}
        db.execute('UPDATE ecs_services SET document=?,internal=?',(json.dumps(document),json.dumps(internal,sort_keys=True,separators=(',',':'))))
    start(emulator)
    def consumed():
        with sqlite3.connect(database) as db: return db.execute("SELECT json_extract(internal,'$.pending') FROM ecs_services").fetchone()==(None,)
    until(consumed)
    assert native(wait(api,task['taskArn'],'RUNNING')) == native(task)
    assert protection(api,tasks)['protectedTasks'][0]['protectionEnabled']
    protect(api,tasks,False)
    settled(api);empty(owner)
    finish(api,owner)


def test_protection_allows_user_stop_health_replacement_and_forced_deletion(runtime):
    _, _, _, owner = runtime
    api,tasks=workers(runtime,1)
    protect(api,tasks)
    api.stop_task(cluster='app',task=tasks[0]['taskArn'])
    assert wait(api,tasks[0]['taskArn'],'STOPPED')['stopCode']=='UserInitiated'
    settled(api)
    task=running(api)[0]
    protect(api,[task])
    docker('exec',native(task),'rm','/healthy')
    until(lambda: any(t['taskArn']!=task['taskArn'] and t['healthStatus']=='HEALTHY' for t in running(api)),timeout=45)
    settled(api)
    assert wait(api,task['taskArn'],'STOPPED')['stoppedReason']=='Task failed container health checks'
    protect(api,running(api))
    finish(api,owner)


def test_protected_old_deployment_respects_capacity_ceiling_until_release(runtime):
    _, _, _, owner = runtime
    api,tasks=workers(runtime,1)
    protect(api,tasks)
    revision=definition(api,containerDefinitions=[container()])
    api.update_service(cluster='app',service='web',taskDefinition=revision['taskDefinitionArn'],deploymentConfiguration={'minimumHealthyPercent':0,'maximumPercent':100})
    until(lambda: describe(api)['deployments'][0]['rolloutStateReason']=='Reconciling the desired tasks')
    assert [t['taskArn'] for t in running(api)] == [tasks[0]['taskArn']]
    assert describe(api)['deployments'][0]['pendingCount']==0
    protect(api,tasks,False)
    settled(api)
    current=running(api)
    assert len(current)==1 and current[0]['taskDefinitionArn']==revision['taskDefinitionArn']
    assert current[0]['taskArn']!=tasks[0]['taskArn']
    finish(api,owner)

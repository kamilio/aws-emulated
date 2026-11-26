import os
import json
import sqlite3
import time

import pytest
from test_ecs import definition
from test_ecs_ecr import registry, http, cleaned
from test_ecs_services import settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached alpine/socat:1.8.0.3')


def service_definition(api,uri,consistency=None):
    container={'name':'web','image':uri+':latest','memory':64,'stopTimeout':1,
        'healthCheck':{'command':['CMD-SHELL',"printf 'GET / HTTP/1.1\\r\\nHost: localhost\\r\\n\\r\\n' | socat - TCP:127.0.0.1:8080 | grep build-"],
            'interval':5,'timeout':2,'retries':2}}
    if consistency is not None:container['versionConsistency']=consistency
    return definition(api,networkMode='bridge',containerDefinitions=[container])['taskDefinitionArn']


def tasks(api):
    arns=api.list_tasks(cluster='app',serviceName='web')['taskArns']
    return api.describe_tasks(cluster='app',tasks=arns)['tasks'] if arns else []


def test_service_scaling_reuses_digest_until_forced_deployment(registry,emulator):
    api,ecr,uri,repo,push,docker,database,endpoint,owner,process=registry
    first=push(1)
    definition_arn=service_definition(api,uri)
    api.create_service(cluster='app',serviceName='web',taskDefinition=definition_arn,desiredCount=1)
    settled(api)
    second=push(2)
    api.update_service(cluster='app',service='web',desiredCount=2)
    settled(api)
    deployed=tasks(api)
    assert len(deployed)==2
    assert {v['containers'][0]['imageDigest'] for v in deployed}=={first}
    for value in deployed:assert http(docker,value).endswith('build-1\n')
    process.kill();process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_ECS_NO_ECR_BINARY') or os.environ.get('AWS_MOCK_ECS_BINARY'))
    api.update_service(cluster='app',service='web',desiredCount=0)
    settled(api);cleaned(docker,owner,first)
    api.update_service(cluster='app',service='web',desiredCount=1)
    if os.environ.get('AWS_MOCK_ECS_NO_ECR_BINARY'):
        deadline=time.monotonic()+10
        while not tasks(api) and time.monotonic()<deadline:time.sleep(.05)
        time.sleep(.5)
        assert len(tasks(api))==1 and tasks(api)[0]['lastStatus']=='PENDING'
        emulator.stop();emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(api)
    assert tasks(api)[0]['containers'][0]['imageDigest']==first
    api.update_service(cluster='app',service='web',forceNewDeployment=True)
    settled(api)
    deployed=tasks(api)
    assert len(deployed)==1 and deployed[0]['containers'][0]['imageDigest']==second
    assert http(docker,deployed[0]).endswith('build-2\n')
    history=api.list_service_deployments(cluster='app',service='web')['serviceDeployments']
    revisions=api.describe_service_revisions(serviceRevisionArns=[v['targetServiceRevisionArn'] for v in history])['serviceRevisions']
    assert {v['containerImages'][0]['imageDigest'] for v in revisions}=={first,second}
    assert all(v['containerImages'][0]['containerName']=='web' and v['containerImages'][0]['image']==uri+':latest' for v in revisions)
    api.delete_service(cluster='app',service='web',force=True)
    settled(api,inactive=True);cleaned(docker,owner,second)


def test_disabled_consistency_resolves_each_new_task(registry):
    api,ecr,uri,repo,push,docker,database,endpoint,owner,process=registry
    first=push(1)
    definition_arn=service_definition(api,uri,'disabled')
    api.create_service(cluster='app',serviceName='web',taskDefinition=definition_arn,desiredCount=1)
    settled(api)
    second=push(2)
    api.update_service(cluster='app',service='web',desiredCount=2)
    settled(api)
    deployed=tasks(api)
    assert {v['containers'][0]['imageDigest'] for v in deployed}=={first,second}
    assert {http(docker,v).splitlines()[-1] for v in deployed}=={'build-1','build-2'}
    api.delete_service(cluster='app',service='web',force=True)
    settled(api,inactive=True)
    cleaned(docker,owner,first);cleaned(docker,owner,second)


def test_service_pin_and_revision_roll_back_with_task_pin(registry,emulator):
    api,ecr,uri,repo,push,docker,database,endpoint,owner,process=registry
    push(1)
    definition_arn=service_definition(api,uri,'enabled')
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_service_image BEFORE UPDATE OF internal ON ecs_tasks
            WHEN json_extract(NEW.internal,'$.images') IS NOT NULL
            BEGIN SELECT RAISE(FAIL,'injected service image failure'); END""")
    api.create_service(cluster='app',serviceName='web',taskDefinition=definition_arn,desiredCount=1)
    deadline=time.monotonic()+15
    while time.monotonic()<deadline:
        if 'injected service image failure' in database.with_name('server.log').read_text():break
        time.sleep(.05)
    else:raise AssertionError('Worker did not reach image pin write')
    with sqlite3.connect(database) as db:
        internal=json.loads(db.execute('SELECT internal FROM ecs_services').fetchone()[0])
        revision=json.loads(db.execute('SELECT revision FROM ecs_service_deployments').fetchone()[0])
        assert not internal.get('images') and not revision.get('containerImages')
    assert docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+owner).stdout.strip()==''
    second=push(2)
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_service_image')
    emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(api)
    deployed=tasks(api)
    assert len(deployed)==1 and deployed[0]['containers'][0]['imageDigest']==second
    assert http(docker,deployed[0]).endswith('build-2\n')
    api.delete_service(cluster='app',service='web',force=True)
    settled(api,inactive=True);cleaned(docker,owner,second)

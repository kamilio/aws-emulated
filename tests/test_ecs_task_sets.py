"""External deployments reconcile real installed processes through ECS task sets."""
import json
import sys
import time

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, definition


def wait(check):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(.1)
    raise AssertionError('Task sets did not settle')


def test_external_task_sets_scale_primary_restart_and_drain(emulator, tmp_path):
    images = tmp_path / 'images.json'
    marker = tmp_path / 'starts'
    images.write_text(json.dumps({'worker:local': {'entryPoint': [sys.executable, '-c',
        f'from pathlib import Path; import time; p=Path({str(marker)!r}); p.open("a").write("start\\n"); time.sleep(120)'],
        'workingDirectory': str(tmp_path)}}))
    process, endpoint, _ = emulator('--ecs-local', str(images), '--docker', '/nonexistent/docker')
    api = client(endpoint)
    api.create_cluster(clusterName='app')
    original = definition(api, networkMode='none', containerDefinitions=[{'name':'worker','image':'worker:local','memory':64,'stopTimeout':1}])
    service = api.create_service(cluster='app', serviceName='external', desiredCount=3,
        deploymentController={'type':'EXTERNAL'})['service']
    assert service['taskSets'] == [] and service['deployments'] == []
    args = dict(cluster='app', service='external')
    request = dict(**args, taskDefinition='app', scale={'value':34,'unit':'PERCENT'},
        clientToken='first', tags=[{'key':'color','value':'blue'}])
    first = api.create_task_set(**request)['taskSet']
    assert first['computedDesiredCount'] == 2
    assert api.create_task_set(**request)['taskSet']['id'] == first['id']
    with pytest.raises(ClientError): api.create_task_set(**{**request,'scale':{'value':20}})
    def sets(): return api.describe_task_sets(**args,include=['TAGS'])['taskSets']
    wait(lambda: sets()[0]['runningCount'] == 2)
    wait(lambda: marker.exists() and len(marker.read_text().splitlines()) == 2)
    primary = api.update_service_primary_task_set(**args,primaryTaskSet=first['taskSetArn'])['taskSet']
    assert primary['status'] == 'PRIMARY'
    assert api.describe_services(cluster='app',services=['external'])['services'][0]['taskDefinition'] == original['taskDefinitionArn']
    second = api.create_task_set(**args,taskDefinition='app',scale={'value':34})['taskSet']
    wait(lambda: len(sets()) == 2 and all(s['runningCount'] == 2 for s in sets()))
    wait(lambda: len(marker.read_text().splitlines()) == 4)
    before = set(api.list_tasks(cluster='app',serviceName='external')['taskArns'])
    process.kill(); process.wait(timeout=15); emulator()
    # Installed processes stop with their owning emulator; durable sets replenish them.
    wait(lambda: len(sets()) == 2 and all(s['runningCount'] == 2 for s in sets()))
    assert len(api.list_tasks(cluster='app',serviceName='external')['taskArns']) == len(before)
    api.update_service_primary_task_set(**args,primaryTaskSet=second['id'])
    assert {s['id']:s['status'] for s in sets()} == {first['id']:'ACTIVE',second['id']:'PRIMARY'}
    api.update_service(**args,desiredCount=1)
    wait(lambda: all(s['runningCount'] == 1 and s['computedDesiredCount'] == 1 for s in sets()))
    with pytest.raises(ClientError): api.delete_task_set(**args,taskSet=first['id'])
    deleted = api.delete_task_set(**args,taskSet=first['id'],force=True)['taskSet']
    assert deleted['status'] == 'DRAINING' and deleted['computedDesiredCount'] == 0
    wait(lambda: len(sets()) == 1)
    assert sets()[0]['id'] == second['id']
    api.delete_service(**args,force=True)
    wait(lambda: api.describe_services(cluster='app',services=['external'])['services'][0]['status'] == 'INACTIVE')
    assert api.list_tasks(cluster='app',desiredStatus='RUNNING')['taskArns'] == []


def test_task_set_validation_scope_tags_and_definition_retention(emulator):
    _, endpoint, _ = emulator('--docker','/nonexistent/docker')
    api = client(endpoint)
    api.create_cluster(clusterName='app')
    original = definition(api,networkMode='none')
    api.create_service(cluster='app',serviceName='external',desiredCount=0,deploymentController={'type':'EXTERNAL'})
    args = dict(cluster='app',service='external')
    for value in [-1,101]:
        with pytest.raises(ClientError):api.create_task_set(**args,taskDefinition='app',scale={'value':value})
    first=api.create_task_set(**args,taskDefinition='app',tags=[{'key':'a','value':'b'}])['taskSet']
    assert first['computedDesiredCount'] == 0
    assert first['scale'] == {'value':100.0,'unit':'PERCENT'}
    api.tag_resource(resourceArn=first['taskSetArn'],tags=[{'key':'color','value':'blue'}])
    api.untag_resource(resourceArn=first['taskSetArn'],tagKeys=['a'])
    assert api.list_tags_for_resource(resourceArn=first['taskSetArn'])['tags'] == [{'key':'color','value':'blue'}]
    assert 'tags' not in api.describe_task_sets(**args)['taskSets'][0]
    assert api.describe_task_sets(**args,taskSets=['missing'])['failures'][0]['reason'] == 'MISSING'
    with pytest.raises(ClientError):api.update_task_set(**args,taskSet='missing',scale={'value':0})
    api.create_service(cluster='app',serviceName='other',desiredCount=0,deploymentController={'type':'EXTERNAL'})
    with pytest.raises(ClientError):api.update_service_primary_task_set(cluster='app',service='other',primaryTaskSet=first['taskSetArn'])
    with pytest.raises(ClientError):api.update_service(**args,taskDefinition='app')
    with pytest.raises(ClientError):api.create_task_set(**args,taskDefinition='app',serviceRegistries=[{'registryArn':'arn:local'}])
    api.deregister_task_definition(taskDefinition=original['taskDefinitionArn'])
    api.delete_task_definitions(taskDefinitions=[original['taskDefinitionArn']])
    assert api.describe_task_definition(taskDefinition=original['taskDefinitionArn'])['taskDefinition']['status'] == 'DELETE_IN_PROGRESS'
    api.delete_task_set(**args,taskSet=first['id'])
    wait(lambda: not api.describe_task_sets(**args)['taskSets'])

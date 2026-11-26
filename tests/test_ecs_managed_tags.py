import os

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start
from test_ecs_runtime import runtime, app, wait
from test_ecs_services import service, settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Set AWS_MOCK_TEST_ECS=1 with a reachable Docker daemon')


def tags(api, arn):
    return {v['key']: v['value'] for v in api.list_tags_for_resource(resourceArn=arn)['tags']}


def test_standalone_managed_tags_limits_protection_replay_and_restart(runtime, emulator):
    process, endpoint, _, _ = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition = app(api)
    request = dict(cluster='app', taskDefinition=definition['taskDefinitionArn'], enableECSManagedTags=True,
                   group='service:spoofed', clientToken='managed-tags', propagateTags='TASK_DEFINITION',
                   tags=[{'key': f'key-{i}', 'value': str(i)} for i in range(49)])
    task = api.run_task(**request)['tasks'][0]; arn = task['taskArn']
    wait(api, arn, 'RUNNING')
    values = tags(api, arn)
    assert len(values) == 51
    assert values['aws:ecs:clusterName'] == 'app' and values['component'] == 'web'
    assert 'aws:ecs:serviceName' not in values
    api.tag_resource(resourceArn=arn, tags=[{'key': 'key-0', 'value': 'changed'}])
    with pytest.raises(ClientError): api.tag_resource(resourceArn=arn, tags=[{'key': 'extra', 'value': 'over limit'}])
    for key in ['aws:ecs:clusterName', 'AWS:ecs:clusterName', 'aWs:custom']:
        with pytest.raises(ClientError): api.tag_resource(resourceArn=arn, tags=[{'key': key, 'value': 'spoofed'}])
        with pytest.raises(ClientError): api.untag_resource(resourceArn=arn, tagKeys=['key-1', key])
    assert tags(api, arn)['key-1'] == '1'
    api.untag_resource(resourceArn=arn, tagKeys=['key-1'])
    api.tag_resource(resourceArn=arn, tags=[{'key': 'extra', 'value': 'now fits'}])
    before = tags(api, arn)
    process.kill(); process.wait(timeout=15); start(emulator)
    assert tags(api, arn) == before
    assert api.run_task(**request)['tasks'][0]['taskArn'] == arn
    assert {v['key']: v['value'] for v in api.describe_tasks(cluster='app', tasks=[arn], include=['TAGS'])['tasks'][0]['tags']} == before
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED')
    assert tags(api, arn) == before


def test_service_managed_tags_toggle_only_affects_new_tasks(runtime, emulator):
    process, endpoint, _, _ = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); app(api)
    service(api, desiredCount=1, enableECSManagedTags=True, propagateTags='SERVICE',
            tags=[{'key': 'environment', 'value': 'development'}])
    settled(api)
    def task():
        tasks = api.list_tasks(cluster='app', serviceName='web')['taskArns']
        assert len(tasks) == 1
        return tasks[0]
    original = task()
    expected = {'aws:ecs:clusterName': 'app', 'aws:ecs:serviceName': 'web', 'environment': 'development'}
    assert tags(api, original) == expected
    api.update_service(cluster='app', service='web', enableECSManagedTags=False)
    settled(api)
    assert task() == original and tags(api, original) == expected
    api.update_service(cluster='app', service='web', forceNewDeployment=True)
    settled(api)
    replacement = task()
    assert replacement != original
    assert tags(api, replacement) == {'environment': 'development'}
    assert tags(api, original) == expected
    api.update_service(cluster='app', service='web', enableECSManagedTags=True, forceNewDeployment=True)
    settled(api)
    latest = task(); assert latest != replacement and tags(api, latest) == expected
    process.kill(); process.wait(timeout=15); start(emulator)
    settled(api)
    assert task() == latest and tags(api, latest) == expected
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True)

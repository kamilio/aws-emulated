import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start, definition
from test_ecs_services import service, settled


@pytest.mark.parametrize('selector', ['family', 'arn'])
def test_service_create_retry_retains_original_definition_after_revision_changes(emulator, selector):
    process, endpoint, _ = start(emulator)
    api = client(endpoint); api.create_cluster(clusterName='app'); original = definition(api)
    selected = 'app' if selector == 'family' else original['taskDefinitionArn']
    created = service(api, taskDefinition=selected, clientToken='retry-create')
    definition(api)
    api.deregister_task_definition(taskDefinition=original['taskDefinitionArn'])
    api.delete_task_definitions(taskDefinitions=[original['taskDefinitionArn']])
    process.kill(); process.wait(timeout=15); start(emulator)
    replay = service(api, taskDefinition=selected, clientToken='retry-create')
    assert replay['serviceArn'] == created['serviceArn']
    assert replay['taskDefinition'] == original['taskDefinitionArn']
    assert replay['deployments'][0]['id'] == created['deployments'][0]['id']
    with pytest.raises(ClientError): service(api, taskDefinition=selected, desiredCount=1, clientToken='retry-create')
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


@pytest.mark.parametrize('token', ['', 'with space', 'x' * 37, '非ASCII'])
def test_invalid_service_create_tokens_do_not_create_services(emulator, token):
    _, endpoint, _ = start(emulator)
    api = client(endpoint); api.create_cluster(clusterName='app'); definition(api)
    with pytest.raises(ClientError): service(api, clientToken=token)
    assert api.list_services(cluster='app')['serviceArns'] == []

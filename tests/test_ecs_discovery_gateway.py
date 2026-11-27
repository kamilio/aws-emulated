import base64
import os

import pytest
import requests

from test_apigatewayv2_discovery import gateway
from test_ecs import definition
from test_ecs_balancers import SERVER
from test_ecs_dependencies import container
from test_ecs_discovery import setup, tasks, registered, cleanup
from test_ecs_logs import until
from test_ecs_runtime import runtime, docker
from test_ecs_services import settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and Python 3.11 image')


def test_gateway_discovers_private_ecs_targets_tracks_health_and_recovers(runtime, emulator):
    process, endpoint, _, owner = runtime
    state = setup(endpoint, kind='SRV')
    api, _, cloud, _, subnet, _, _, registry = state
    app = definition(api, networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[container('web', SERVER.replace("os.environ['LABEL']", "os.environ['HOSTNAME']"), portMappings=[{'containerPort':8080}], healthCheck={'command':['CMD-SHELL','test ! -f /unhealthy'],'interval':5,'timeout':2,'retries':1})])
    api.update_service(cluster='app', service='web', taskDefinition=app['taskDefinitionArn'], desiredCount=2, healthCheckGracePeriodSeconds=300)
    settled(api)
    current = tasks(api); identities = {t['taskArn']:t['containers'][0]['runtimeId'] for t in current}
    gateway_api, aid, _, link, url = gateway(endpoint, [subnet], registry['Arn'] + '?ECS_SERVICE_NAME=web')
    labels = {task:docker('exec', native, 'printenv', 'HOSTNAME').strip() for task, native in identities.items()}
    def traffic():
        body = b'\x00Cloud Map to real ECS\xff'
        response = requests.post(url, data=body, timeout=15)
        assert response.status_code == 200, response.text
        value = response.json(); assert base64.b64decode(value['body']) == body
        return value['label']
    assert {traffic() for _ in range(8)} <= set(labels.values())
    first, second = current
    first_id = first['taskArn'].rsplit('/',1)[1]
    docker('exec', identities[first['taskArn']], 'touch', '/unhealthy')
    until(lambda: cloud.get_instances_health_status(ServiceId=registry['Id'])['Status'][first_id] == 'UNHEALTHY', timeout=30)
    assert {traffic() for _ in range(5)} == {labels[second['taskArn']]}
    docker('exec', identities[first['taskArn']], 'rm', '/unhealthy')
    until(lambda: cloud.get_instances_health_status(ServiceId=registry['Id'])['Status'][first_id] == 'HEALTHY', timeout=30)
    process.kill(); process.wait(timeout=15)
    if reduced := os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_NO_EC2_BINARY'):
        process, _, _ = emulator(executable=reduced)
        assert requests.get(url, timeout=5).status_code == 502
        assert all(docker('inspect', '--format', '{{.State.Running}}', native).strip() == 'true' for native in identities.values())
        process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(api)
    assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in tasks(api)} == identities
    assert {traffic() for _ in range(5)} <= set(labels.values())
    api.update_service(cluster='app', service='web', desiredCount=1); settled(api)
    remaining, = tasks(api)
    until(lambda: len(registered(cloud, registry)) == 1)
    assert traffic() == labels[remaining['taskArn']]
    gateway_api.delete_api(ApiId=aid); gateway_api.delete_vpc_link(VpcLinkId=link)
    cleanup(state, owner)
    assert docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner='+owner).strip() == ''

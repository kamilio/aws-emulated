"""Express gateway services run installed HTTP workers through ordinary ECS."""
import json
import sys
import time

import pytest
import requests

from test_ecs import client
from test_elbv2 import free_port, network
from test_instances import ec2_client


def wait(check):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(.1)
    raise AssertionError('Express service did not settle')


@pytest.mark.parametrize('with_role', [False, True], ids=['standalone','role'])
def test_express_http_create_update_restart_delete(emulator, tmp_path, with_role):
    from test_ecs_credentials import api, role
    worker = tmp_path / 'worker.py'
    worker.write_text('''import http.server,sys
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  body=sys.argv[1].encode()
  self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers()
  self.wfile.write(body)
 def log_message(self,*args):pass
http.server.HTTPServer(('127.0.0.1',int(sys.argv[2])),Handler).serve_forever()
''')
    manifest = tmp_path / 'images.json'
    manifest.write_text(json.dumps({
        f'worker:{version}': {'entryPoint': [sys.executable, '-u', str(worker), version],
                            'workingDirectory': str(tmp_path)}
        for version in ['v1', 'v2']
    }))
    process, endpoint, _ = emulator('--ecs-local', str(manifest), '--docker', '/nonexistent/docker')
    ecs = client(endpoint)
    _, subnets = network(ec2_client(endpoint))
    cluster = ecs.create_cluster(clusterName='app')['cluster']['clusterArn']
    execution_role = 'arn:aws:iam::000000000000:role/express-execution'
    task_role = role(api(endpoint, 'iam')) if with_role else None
    infrastructure_role = 'arn:aws:iam::000000000000:role/express-infrastructure'
    port = free_port()
    primary = {'image': 'worker:v1', 'containerPort': port, 'command': [str(port)]}
    scaling = {'minTaskCount': 1, 'maxTaskCount': 2}
    created = ecs.create_express_gateway_service(
        cluster='app', serviceName='http', executionRoleArn=execution_role,
        infrastructureRoleArn=infrastructure_role, **({"taskRoleArn": task_role} if with_role else {}),
        networkConfiguration={'subnets': subnets}, cpu='256', memory='512',
        primaryContainer=primary, scalingTarget=scaling, healthCheckPath='/ready',
    )['service']
    arn = created['serviceArn']
    assert created['cluster'] == cluster
    assert created['serviceName'] == 'http'
    assert created['infrastructureRoleArn'] == infrastructure_role

    def ordinary_service():
        return ecs.describe_services(cluster=cluster, services=[arn])['services'][0]

    def running_tasks():
        arns = ecs.list_tasks(cluster=cluster, serviceName='http')['taskArns']
        return ecs.describe_tasks(cluster=cluster, tasks=arns)['tasks'] if arns else []

    with requests.Session() as http:
        http.trust_env = False

        def serves(port, version):
            try:
                response = http.get(f'http://127.0.0.1:{port}/ready', timeout=1)
                return response.status_code == 200 and response.text == version
            except requests.ConnectionError:
                return False

        wait(lambda: serves(port, 'v1'))
        service = ordinary_service()
        assert service['desiredCount'] == 1
        assert service['launchType'] == 'FARGATE'
        assert service['networkConfiguration']['awsvpcConfiguration']['subnets'] == subnets
        assert ecs.list_services(cluster=cluster)['serviceArns'] == [arn]
        original_definition = service['taskDefinition']
        definition = ecs.describe_task_definition(taskDefinition=original_definition)['taskDefinition']
        assert definition['cpu'] == '256' and definition['memory'] == '512'
        assert definition['executionRoleArn'] == execution_role
        assert definition.get('taskRoleArn') == task_role
        assert definition['networkMode'] == 'awsvpc'
        container = definition['containerDefinitions'][0]
        assert container['name'] == 'Main'
        assert container['image'] == primary['image']
        assert container['command'] == primary['command']
        tasks = wait(lambda: [t for t in running_tasks() if t['lastStatus'] == 'RUNNING'])
        assert len(tasks) == 1
        assert tasks[0]['containers'][0]['name'] == 'Main'
        described = ecs.describe_express_gateway_service(serviceArn=arn)['service']
        configuration = described['activeConfigurations'][0]
        assert configuration['taskDefinitionArn'] == original_definition
        assert configuration['ingressPaths'][0]['endpoint'] == f'http://127.0.0.1:{port}'
        assert configuration['primaryContainer'] == primary
        assert configuration['scalingTarget']['minTaskCount'] == 1
        assert configuration['scalingTarget']['maxTaskCount'] == 2

        next_port = port if with_role else free_port()
        updated_primary = {'image': 'worker:v2', 'containerPort': next_port, 'command': [str(next_port)]}
        updated = ecs.update_express_gateway_service(serviceArn=arn, primaryContainer=updated_primary)['service']
        assert updated['serviceArn'] == arn
        assert updated['targetConfiguration']['primaryContainer'] == updated_primary
        wait(lambda: serves(next_port, 'v2'))
        wait(lambda: len(running_tasks()) == 1 and all(
            t['taskDefinitionArn'] != original_definition for t in running_tasks()))
        assert ordinary_service()['taskDefinition'] != original_definition
        wait(lambda: not serves(port, 'v1'))

        process.kill()
        process.wait(timeout=15)
        emulator()
        wait(lambda: serves(next_port, 'v2'))
        restored = ecs.describe_express_gateway_service(serviceArn=arn)['service']
        assert restored['serviceArn'] == arn and restored['cluster'] == cluster
        assert restored['activeConfigurations'][0]['primaryContainer'] == updated_primary
        assert ordinary_service()['desiredCount'] == 1

        deleted = ecs.delete_express_gateway_service(serviceArn=arn)['service']
        assert deleted['serviceArn'] == arn
        wait(lambda: ordinary_service()['status'] == 'INACTIVE')
        wait(lambda: not running_tasks())
        assert ecs.list_services(cluster=cluster)['serviceArns'] == []
        with pytest.raises(requests.ConnectionError):
            http.get(f'http://127.0.0.1:{next_port}/ready', timeout=1)


def test_express_supplied_definition_default_network_and_workflow(emulator):
    from test_stepfunctions_ecs_sdk import read_catalog
    from test_stepfunctions import client as states

    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    ecs = client(endpoint)
    definition = ecs.register_task_definition(
        family='provided', requiresCompatibilities=['FARGATE'], networkMode='awsvpc',
        cpu='256', memory='512', containerDefinitions=[{
            'name': 'Main', 'image': 'test:provided',
            'portMappings': [{'name': 'web', 'containerPort': 8080, 'protocol': 'tcp'}],
        }])['taskDefinition']['taskDefinitionArn']
    created = ecs.create_express_gateway_service(
        infrastructureRoleArn='arn:aws:iam::000000000000:role/express',
        taskDefinitionArn=definition, scalingTarget={'minTaskCount': 0, 'maxTaskCount': 2},
        tags=[{'key': 'purpose', 'value': 'test'}])['service']
    arn = created['serviceArn']
    config = created['activeConfigurations'][0]
    assert config['taskDefinitionArn'] == definition
    assert config['primaryContainer']['image'] == 'test:provided'
    assert config['networkConfiguration']['subnets']
    assert config['healthCheckPath'] == '/ping'
    assert config['scalingTarget']['autoScalingTargetValue'] == 60
    assert ecs.list_task_definitions()['taskDefinitionArns'] == [definition]
    assert ecs.describe_services(services=[arn])['services'][0]['desiredCount'] == 0
    result = read_catalog(states(endpoint), {
        'describeExpressGatewayService': {'ServiceArn': arn, 'Include': ['TAGS']},
    })['describeExpressGatewayService']['Service']
    assert result['ServiceArn'] == arn
    assert result['Tags'] == [{'Key': 'purpose', 'Value': 'test'}]
    assert result['ActiveConfigurations'][0]['TaskDefinitionArn'] == definition
    updated = ecs.update_express_gateway_service(serviceArn=arn, healthCheckPath='/health',
        scalingTarget={'autoScalingMetric': 'AVERAGE_MEMORY', 'autoScalingTargetValue': 70})['service']
    assert updated['targetConfiguration']['scalingTarget'] == {
        'minTaskCount': 0, 'maxTaskCount': 2, 'autoScalingMetric': 'AVERAGE_MEMORY', 'autoScalingTargetValue': 70}
    assert ecs.describe_services(services=[arn])['services'][0]['desiredCount'] == 0
    assert updated['targetConfiguration']['taskDefinitionArn'] == definition
    assert updated['targetConfiguration']['healthCheckPath'] == '/health'
    assert ecs.list_task_definitions()['taskDefinitionArns'] == [definition]
    ecs.delete_express_gateway_service(serviceArn=arn)


def test_express_validation_rolls_back_generated_revisions(emulator):
    from botocore.exceptions import ClientError

    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    ecs = client(endpoint)
    ecs.create_cluster(clusterName='app')
    base = dict(cluster='app', serviceName='test',
                infrastructureRoleArn='arn:aws:iam::000000000000:role/express',
                executionRoleArn='arn:aws:iam::000000000000:role/execute',
                primaryContainer={'image': 'test:v1'}, scalingTarget={'minTaskCount': 0, 'maxTaskCount': 1})
    for changes in [{'healthCheckPath': 'invalid'}, {'scalingTarget': {'minTaskCount': 3, 'maxTaskCount': 1}},
                    {'networkConfiguration': {'subnets': []}}, {'cpu': '9'},
                    {'taskDefinitionArn': 'arn:aws:ecs:us-east-1:000000000000:task-definition/test:1'}]:
        with pytest.raises(ClientError):
            ecs.create_express_gateway_service(**(base | changes))
    assert ecs.list_task_definitions()['taskDefinitionArns'] == []
    assert ecs.list_services(cluster='app')['serviceArns'] == []
    service = ecs.create_express_gateway_service(**base)['service']
    arn = service['serviceArn']
    before = ecs.describe_express_gateway_service(serviceArn=arn)['service']
    assert before['activeConfigurations'][0]['primaryContainer']['containerPort'] == 80
    with pytest.raises(ClientError):
        ecs.update_express_gateway_service(serviceArn=arn, primaryContainer={'image': 'test:v2'},
                                           networkConfiguration={'subnets': []})
    assert ecs.describe_express_gateway_service(serviceArn=arn)['service'] == before
    assert len(ecs.list_task_definitions()['taskDefinitionArns']) == 1
    with pytest.raises(ClientError):
        client(endpoint, account='111111111111').describe_express_gateway_service(serviceArn=arn)


def test_custom_definition_requires_single_named_tcp_mapping_on_main(emulator):
    from botocore.exceptions import ClientError

    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    ecs = client(endpoint)
    ecs.create_cluster(clusterName='app')
    port = {'containerPort': 8000, 'name': 'web'}
    for name, ports in [('worker', [port]), ('Main', []), ('Main', [{'containerPort': 8000}]),
                        ('Main', [dict(port, protocol='udp')]),
                        ('Main', [port, {'containerPort': 8001, 'name': 'metrics'}])]:
        definition = ecs.register_task_definition(
            family='wrong', requiresCompatibilities=['FARGATE'], networkMode='awsvpc',
            cpu='256', memory='512', containerDefinitions=[{
                'name': name, 'image': 'test:unused', 'portMappings': ports,
            }])['taskDefinition']['taskDefinitionArn']
        with pytest.raises(ClientError, match='InvalidParameterException'):
            ecs.create_express_gateway_service(cluster='app', serviceName='invalid',
                infrastructureRoleArn='arn:aws:iam::000000000000:role/express',
                taskDefinitionArn=definition, scalingTarget={'minTaskCount': 0})
    assert not ecs.list_services(cluster='app')['serviceArns']

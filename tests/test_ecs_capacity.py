import collections
import os

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start
from test_ecs_runtime import runtime, docker, wait
from test_ecs_network import app, configuration, ec2_client, network, released
from test_ecs_services import describe, settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Set AWS_MOCK_TEST_ECS=1 with a reachable Docker daemon')
MIXED = [{'capacityProvider': 'FARGATE', 'base': 1, 'weight': 1}, {'capacityProvider': 'FARGATE_SPOT', 'weight': 1}]
SPOT = [{'capacityProvider': 'FARGATE_SPOT', 'weight': 1}]


def setup(api):
    api.create_cluster(clusterName='app', capacityProviders=['FARGATE', 'FARGATE_SPOT'], defaultCapacityProviderStrategy=MIXED)
    app(api)


def tasks(api):
    arns = api.list_tasks(cluster='app', serviceName='web')['taskArns']
    return api.describe_tasks(cluster='app', tasks=arns)['tasks'] if arns else []


def distribution(values):
    return dict(collections.Counter(v.get('capacityProviderName', 'launch-type') for v in values))


def test_default_capacity_strategy_runs_real_tasks_with_base_weights_and_durable_replay(runtime, emulator):
    process, endpoint, _, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2); setup(api)
    request = dict(cluster='app', taskDefinition='app', count=5, clientToken='capacity-replay', networkConfiguration=configuration(subnet, group))
    created = api.run_task(**request)['tasks']
    assert distribution(created) == {'FARGATE': 3, 'FARGATE_SPOT': 2}
    running = [wait(api, v['taskArn'], 'RUNNING') for v in created]
    assert all(v['launchType'] == 'FARGATE' for v in running)
    for provider in ['FARGATE', 'FARGATE_SPOT']:
        native = next(v['containers'][0]['runtimeId'] for v in running if v['capacityProviderName'] == provider)
        assert docker('exec', native, 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip() == '200'
    api.put_cluster_capacity_providers(cluster='app', capacityProviders=['FARGATE', 'FARGATE_SPOT'], defaultCapacityProviderStrategy=SPOT)
    with pytest.raises(ClientError): api.put_cluster_capacity_providers(cluster='app', capacityProviders=['FARGATE_SPOT'], defaultCapacityProviderStrategy=SPOT)
    process.kill(); process.wait(timeout=15); start(emulator)
    replay = api.run_task(**request)['tasks']
    assert {v['taskArn'] for v in replay} == {v['taskArn'] for v in running}
    assert distribution(replay) == {'FARGATE': 3, 'FARGATE_SPOT': 2}
    assert len(docker('ps', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()) == 10
    for value in running: api.stop_task(cluster='app', task=value['taskArn'])
    for value in running: wait(api, value['taskArn'], 'STOPPED')
    released(ec2, owner, subnet)
    api.put_cluster_capacity_providers(cluster='app', capacityProviders=[], defaultCapacityProviderStrategy=[])
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_service_strategy_defaults_updates_scaling_force_deployments_and_launch_type_transition(runtime, emulator):
    process, endpoint, _, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2); setup(api)
    created = api.create_service(cluster='app', serviceName='web', taskDefinition='app', desiredCount=3, networkConfiguration=configuration(subnet, group))['service']
    assert created['capacityProviderStrategy'] == MIXED and 'launchType' not in created
    settled(api, timeout=150)
    assert distribution(tasks(api)) == {'FARGATE': 2, 'FARGATE_SPOT': 1}
    assert api.list_services(cluster='app', launchType='FARGATE')['serviceArns'] == [created['serviceArn']]
    stats = {v['name']: v['value'] for v in api.describe_clusters(clusters=['app'], include=['STATISTICS'])['clusters'][0]['statistics']}
    assert stats['activeFargateServiceCount'] == '1' and stats['activeEC2ServiceCount'] == '0'
    api.put_cluster_capacity_providers(cluster='app', capacityProviders=['FARGATE', 'FARGATE_SPOT'], defaultCapacityProviderStrategy=SPOT)
    retry = api.create_service(cluster='app', serviceName='web', taskDefinition='app', desiredCount=3, networkConfiguration=configuration(subnet, group))['service']
    assert retry['capacityProviderStrategy'] == MIXED
    api.update_service(cluster='app', service='web', desiredCount=5)
    settled(api, timeout=150)
    assert describe(api)['capacityProviderStrategy'] == MIXED
    assert distribution(tasks(api)) == {'FARGATE': 3, 'FARGATE_SPOT': 2}
    before = {v['taskArn']: v['containers'][0]['runtimeId'] for v in tasks(api)}
    deployment = describe(api)['deployments'][0]['id']
    api.update_service(cluster='app', service='web', capacityProviderStrategy=SPOT)
    assert describe(api)['deployments'][0]['id'] == deployment
    assert {v['taskArn']: v['containers'][0]['runtimeId'] for v in tasks(api)} == before
    process.kill(); process.wait(timeout=15); start(emulator); settled(api)
    assert describe(api)['capacityProviderStrategy'] == SPOT
    assert {v['taskArn']: v['containers'][0]['runtimeId'] for v in tasks(api)} == before
    api.update_service(cluster='app', service='web', desiredCount=1)
    settled(api, timeout=150)
    assert distribution(tasks(api)) == {'FARGATE_SPOT': 1}
    old = tasks(api)[0]['taskArn']
    api.update_service(cluster='app', service='web', forceNewDeployment=True)
    settled(api, timeout=150)
    assert distribution(tasks(api)) == {'FARGATE_SPOT': 1} and tasks(api)[0]['taskArn'] != old
    current = tasks(api)[0]['taskArn']
    result = api.update_service(cluster='app', service='web', capacityProviderStrategy=[])['service']
    assert result['capacityProviderStrategy'] == [] and result['launchType'] == 'FARGATE'
    api.update_service(cluster='app', service='web', desiredCount=2)
    settled(api)
    assert distribution(tasks(api)) == {'FARGATE_SPOT': 1, 'launch-type': 1}
    api.stop_task(cluster='app', task=current); wait(api, current, 'STOPPED'); settled(api)
    assert distribution(tasks(api)) == {'launch-type': 2}
    api.put_cluster_capacity_providers(cluster='app', capacityProviders=[], defaultCapacityProviderStrategy=[])
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True); released(ec2, owner, subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_capacity_strategy_validation_and_cluster_defaults_are_atomic(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2); setup(api)
    for strategy in [[{'capacityProvider':'FARGATE','weight':0}], [{'capacityProvider':'FARGATE','weight':1},{'capacityProvider':'FARGATE','weight':2}], [{'capacityProvider':'FARGATE','base':1,'weight':1},{'capacityProvider':'FARGATE_SPOT','base':1,'weight':1}], [{'capacityProvider':'missing','weight':1}], [{'capacityProvider':'FARGATE','weight':1001}]]:
        with pytest.raises(ClientError): api.run_task(cluster='app', taskDefinition='app', capacityProviderStrategy=strategy, networkConfiguration=configuration(subnet, group))
        with pytest.raises(ClientError): api.create_service(cluster='app', serviceName='invalid', taskDefinition='app', desiredCount=1, capacityProviderStrategy=strategy, networkConfiguration=configuration(subnet, group))
    with pytest.raises(ClientError): api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE', capacityProviderStrategy=MIXED, networkConfiguration=configuration(subnet, group))
    with pytest.raises(ClientError): api.create_cluster(clusterName='invalid', capacityProviders=['FARGATE'], defaultCapacityProviderStrategy=SPOT)
    assert api.list_tasks(cluster='app')['taskArns'] == [] and api.list_services(cluster='app')['serviceArns'] == []
    assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    before = api.describe_clusters(clusters=['app'])['clusters'][0]
    with pytest.raises(ClientError): api.put_cluster_capacity_providers(cluster='app', capacityProviders=['FARGATE'], defaultCapacityProviderStrategy=MIXED)
    assert api.describe_clusters(clusters=['app'])['clusters'][0] == before
    api.create_service(cluster='app', serviceName='web', taskDefinition='app', desiredCount=0, networkConfiguration=configuration(subnet, group))
    before_service = settled(api)
    before = api.describe_clusters(clusters=['app'])['clusters'][0]
    with pytest.raises(ClientError): api.update_service(cluster='app', service='web', capacityProviderStrategy=[{'capacityProvider':'FARGATE','weight':0}])
    assert describe(api) == before_service
    with pytest.raises(ClientError): api.put_cluster_capacity_providers(cluster='app', capacityProviders=['FARGATE_SPOT'], defaultCapacityProviderStrategy=SPOT)
    assert api.describe_clusters(clusters=['app'])['clusters'][0] == before
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)
    api.put_cluster_capacity_providers(cluster='app', capacityProviders=[], defaultCapacityProviderStrategy=[])
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)

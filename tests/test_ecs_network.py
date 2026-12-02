import json
import os
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_ecs import client, definition, start
from test_ecs_runtime import runtime, docker, wait, empty, IMAGE, SERVER
from test_ecs_services import settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Set AWS_MOCK_TEST_ECS=1 with a reachable Docker daemon')


def ec2_client(endpoint, account='000000000000', region='us-east-1'):
    return boto3.client('ec2', endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}))


def network(api):
    vpc = api.create_vpc(CidrBlock='10.243.0.0/16')['Vpc']['VpcId']
    subnet = api.create_subnet(VpcId=vpc, CidrBlock='10.243.1.0/24', AvailabilityZone='us-east-1a')['Subnet']['SubnetId']
    group = api.create_security_group(VpcId=vpc, GroupName='tasks', Description='local tasks')['GroupId']
    return vpc, subnet, group


def app(api, **kwargs):
    request = dict(networkMode='awsvpc', cpu='256', memory='512', requiresCompatibilities=['FARGATE'], containerDefinitions=[{'name': 'web', 'image': IMAGE, 'entryPoint': ['python3', '-u', '-c'], 'command': [SERVER], 'memory': 128, 'stopTimeout': 2, 'environment': [{'name': 'ENVIRONMENT', 'value': 'fargate'}], 'portMappings': [{'containerPort': 8080}]}])
    request.update(kwargs)
    return definition(api, **request)


def configuration(subnet, group, public=False):
    return {'awsvpcConfiguration': {'subnets': [subnet], 'securityGroups': [group], 'assignPublicIp': 'ENABLED' if public else 'DISABLED'}}


def released(ec2, owner, subnet):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if not ec2.describe_network_interfaces()['NetworkInterfaces']:
            assert ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount'] == 251
            empty(owner)
            assert docker('network', 'ls', '-q', '--filter', 'label=aws-emulated.ecs.owner=' + owner).strip() == ''
            return
        time.sleep(.1)
    raise AssertionError(ec2.describe_network_interfaces())


def test_fargate_real_private_and_public_http_interface_protection_restart_and_cleanup(runtime, emulator):
    process, endpoint, database, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2)
    api.create_cluster(clusterName='app'); app(api)
    request = dict(cluster='app', taskDefinition='app', launchType='FARGATE', networkConfiguration=configuration(subnet, group, True), count=2, clientToken='network-replay')
    tasks = api.run_task(**request)['tasks']
    tasks = [wait(api, t['taskArn'], 'RUNNING') for t in tasks]
    interfaces = ec2.describe_network_interfaces()['NetworkInterfaces']
    assert len(interfaces) == 2
    assert ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount'] == 249
    assert all(t['launchType'] == 'FARGATE' and t['platformVersion'] == '1.4.0' and t['availabilityZone'] == 'us-east-1a' for t in tasks)
    with sqlite3.connect(database) as db:
        internals = [json.loads(row[0]) for row in db.execute('SELECT internal FROM ecs_tasks ORDER BY arn')]
    before_native = {t['taskArn']: t['containers'][0]['runtimeId'] for t in tasks}
    for task in tasks:
        details = {v['name']: v['value'] for v in task['attachments'][0]['details']}
        assert task['attachments'][0]['status'] == 'ATTACHED'
        eni = next(v for v in interfaces if v['NetworkInterfaceId'] == details['networkInterfaceId'])
        assert eni['RequesterManaged'] and eni['Status'] == 'in-use'
        assert eni['PrivateIpAddress'] == details['privateIPv4Address']
        assert task['containers'][0]['networkInterfaces'][0]['privateIpv4Address'] == eni['PrivateIpAddress']
        for action, params in [('delete_network_interface', {}), ('modify_network_interface_attribute', {'Description': {'Value': 'not yours'}}), ('assign_private_ip_addresses', {'SecondaryPrivateIpAddressCount': 1})]:
            with pytest.raises(ClientError): getattr(ec2, action)(NetworkInterfaceId=eni['NetworkInterfaceId'], **params)
        response = json.loads(docker('exec', task['containers'][0]['runtimeId'], 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://" + eni['PrivateIpAddress'] + ":8080').read().decode())"))
        assert response['environment'] == 'fargate'
        response = docker('run', '--rm', '--network', 'host', '--label', 'aws-emulated.ecs.owner=' + owner, '--entrypoint', 'python3', IMAGE, '-c', "import urllib.request;print(urllib.request.urlopen('http://" + eni['Association']['PublicIp'] + ":8080').status)")
        assert response.strip() == '200'
    # Tasks on the same subnet communicate through their actual private addresses.
    private = tasks[1]['containers'][0]['networkInterfaces'][0]['privateIpv4Address']
    assert docker('exec', tasks[0]['containers'][0]['runtimeId'], 'python3', '-c', f"import urllib.request;print(urllib.request.urlopen('http://{private}:8080').status)").strip() == '200'
    with pytest.raises(ClientError): ec2.delete_subnet(SubnetId=subnet)
    with pytest.raises(ClientError): ec2.delete_security_group(GroupId=group)
    stats = {v['name']: v['value'] for v in api.describe_clusters(clusters=['app'], include=['STATISTICS'])['clusters'][0]['statistics']}
    assert stats['runningFargateTasksCount'] == '2' and stats['runningEC2TasksCount'] == '0'
    process.kill(); process.wait(timeout=15); start(emulator)
    for arn, native in before_native.items(): assert wait(api, arn, 'RUNNING')['containers'][0]['runtimeId'] == native
    assert {v['taskArn'] for v in api.run_task(**request)['tasks']} == set(before_native)
    for internal in internals:
        native = json.loads(docker('inspect', internal['network']['anchor']))[0]
        assert native['State']['Running']
        assert native['NetworkSettings']['Networks'][internal['network']['name']]['IPAddress'] == internal['network']['privateIp']
    for arn in before_native: api.stop_task(cluster='app', task=arn)
    for arn in before_native: wait(api, arn, 'STOPPED')
    released(ec2, owner, subnet)
    for arn in before_native: assert api.describe_tasks(cluster='app', tasks=[arn])['tasks'][0]['attachments'][0]['status'] == 'DELETED'
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_awsvpc_task_containers_share_localhost_without_sharing_other_tasks(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2); api.create_cluster(clusterName='app')
    definition(api, networkMode='awsvpc', containerDefinitions=[
        {'name': 'web', 'image': IMAGE, 'entryPoint': ['python3', '-u', '-c'], 'command': [SERVER], 'memory': 128},
        {'name': 'sidecar', 'image': IMAGE, 'entryPoint': ['python3', '-c'], 'command': ['import time;time.sleep(600)'], 'memory': 64},
    ])
    arn = api.run_task(cluster='app', taskDefinition='app', networkConfiguration=configuration(subnet, group))['tasks'][0]['taskArn']
    task = wait(api, arn, 'RUNNING')
    sidecar = next(v for v in task['containers'] if v['name'] == 'sidecar')['runtimeId']
    assert docker('exec', sidecar, 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip() == '200'
    modes = {json.loads(docker('inspect', v['runtimeId']))[0]['HostConfig']['NetworkMode'] for v in task['containers']}
    assert len(modes) == 1 and next(iter(modes)).startswith('container:')
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED'); released(ec2, owner, subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_failed_fargate_image_launch_releases_network_resources(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2); api.create_cluster(clusterName='app')
    app(api, containerDefinitions=[{'name': 'web', 'image': 'INVALID///image', 'memory': 128}])
    arn = api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE', networkConfiguration=configuration(subnet, group))['tasks'][0]['taskArn']
    stopped = wait(api, arn, 'STOPPED')
    assert stopped['stopCode'] == 'TaskFailedToStart'
    released(ec2, owner, subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_interface_release_write_failure_recovers_without_freeing_twice(runtime, emulator):
    process, endpoint, database, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2); api.create_cluster(clusterName='app'); app(api)
    arn = api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE', networkConfiguration=configuration(subnet, group))['tasks'][0]['taskArn']
    wait(api, arn, 'RUNNING')
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_eni_release BEFORE DELETE ON ec2_resources
            WHEN OLD.kind='network-interface' AND json_extract(OLD.document,'$.requesterManaged')=1
            BEGIN SELECT RAISE(FAIL,'injected ENI release write failure'); END""")
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED')
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if 'injected ENI release write failure' in database.with_name('server.log').read_text(): break
        time.sleep(.1)
    else: raise AssertionError('Cleanup did not reach the injected failure')
    assert len(ec2.describe_network_interfaces()['NetworkInterfaces']) == 1
    assert ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount'] == 250
    empty(owner)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_eni_release')
    process, _, _ = start(emulator); released(ec2, owner, subnet)
    process.kill(); process.wait(timeout=15); start(emulator); released(ec2, owner, subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_awsvpc_request_validation_and_partial_batch_allocation_are_atomic(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2); api.create_cluster(clusterName='app'); app(api)
    other = ec2.create_vpc(CidrBlock='10.242.0.0/16')['Vpc']['VpcId']
    foreign_group = ec2.create_security_group(VpcId=other, GroupName='other', Description='other')['GroupId']
    for config in [configuration('subnet-missing',group), configuration(subnet, foreign_group), {'awsvpcConfiguration': {'subnets': [subnet,subnet]}}, {'awsvpcConfiguration': {'subnets': [subnet], 'assignPublicIp': 'WRONG'}}]:
        with pytest.raises(ClientError): api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE', networkConfiguration=config)
        with pytest.raises(ClientError): api.create_service(cluster='app', serviceName='invalid', taskDefinition='app', desiredCount=1, launchType='FARGATE', networkConfiguration=config)
    for other_api in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        other_api.create_cluster(clusterName='app'); app(other_api)
        with pytest.raises(ClientError): other_api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE', networkConfiguration=configuration(subnet, group))
    api.put_cluster_capacity_providers(cluster='app', capacityProviders=['FARGATE'], defaultCapacityProviderStrategy=[{'capacityProvider': 'FARGATE', 'weight': 1}])
    with pytest.raises(ClientError): api.run_task(cluster='app', taskDefinition='app', capacityProviderStrategy=[{'capacityProvider':'FARGATE_SPOT','weight':1}], networkConfiguration=configuration(subnet, group))
    with pytest.raises(ClientError): api.create_service(cluster='app', serviceName='implicit', taskDefinition='app', desiredCount=1, capacityProviderStrategy=[{'capacityProvider':'FARGATE_SPOT','weight':1}], networkConfiguration=configuration(subnet, group))
    tiny = ec2.create_subnet(VpcId=vpc, CidrBlock='10.243.2.0/28')['Subnet']['SubnetId']
    reserved = ec2.create_network_interface(SubnetId=tiny, SecondaryPrivateIpAddressCount=9)['NetworkInterface']['NetworkInterfaceId']
    with pytest.raises(ClientError): api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE', networkConfiguration=configuration(tiny, group), count=2)
    assert api.list_tasks(cluster='app')['taskArns'] == []
    assert api.list_services(cluster='app')['serviceArns'] == []
    assert [v['NetworkInterfaceId'] for v in ec2.describe_network_interfaces()['NetworkInterfaces']] == [reserved]
    assert ec2.describe_subnets(SubnetIds=[tiny])['Subnets'][0]['AvailableIpAddressCount'] == 1
    empty(owner)
    ec2.delete_network_interface(NetworkInterfaceId=reserved); ec2.delete_subnet(SubnetId=tiny)
    ec2.delete_security_group(GroupId=foreign_group); ec2.delete_vpc(VpcId=other)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_running_network_tasks_can_be_stopped_with_ec2_module_disabled(runtime, emulator):
    # Omit EC2, retaining Logs (cli,ecs,logs) for the full build's saved writers.
    binary = os.environ.get('AWS_MOCK_ECS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ECS_ONLY_BINARY to verify network cleanup without EC2')
    process, endpoint, database, owner = runtime
    api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnet, group = network(ec2); api.create_cluster(clusterName='app'); app(api)
    arn = api.run_task(cluster='app', taskDefinition='app', launchType='FARGATE', networkConfiguration=configuration(subnet, group))['tasks'][0]['taskArn']
    before = wait(api, arn, 'RUNNING')
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    assert wait(api, arn, 'RUNNING')['containers'][0]['runtimeId'] == before['containers'][0]['runtimeId']
    api.stop_task(cluster='app', task=arn); wait(api, arn, 'STOPPED')
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            if db.execute("SELECT json_extract(internal,'$.cleaned') FROM ecs_tasks WHERE arn=?", [arn]).fetchone()[0]:
                assert db.execute("SELECT count(*) FROM ec2_resources WHERE kind='network-interface'").fetchone()[0] == 0
                break
        time.sleep(.1)
    else: raise AssertionError('ECS-only worker did not release the saved ENI')
    empty(owner)
    process.kill(); process.wait(timeout=15); start(emulator); released(ec2, owner, subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)

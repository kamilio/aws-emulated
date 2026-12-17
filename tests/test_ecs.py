import copy
import os
import sqlite3

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, account='000000000000', region='us-east-1'):
    return boto3.client('ecs', endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}))


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))


def definition(api, family='app', **kwargs):
    request = dict(family=family, containerDefinitions=[{'name': 'web', 'image': 'public.ecr.aws/lambda/python:3.11', 'command': ['python3', '-c', 'print("hello")'], 'memory': 64}])
    request.update(kwargs)
    return api.register_task_definition(**request)['taskDefinition']


def test_clusters_tags_updates_isolation_and_restart(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint)
    first = api.create_cluster(clusterName='application', tags=[{'key': 'env', 'value': 'dev'}], settings=[{'name': 'containerInsights', 'value': 'enabled'}], configuration={'executeCommandConfiguration': {'logging': 'NONE'}})['cluster']
    arn = first['clusterArn']
    assert api.create_cluster(clusterName='application')['cluster'] == first
    result = api.describe_clusters(clusters=['application', 'missing'])
    assert result['failures'] == [{'arn': 'missing', 'reason': 'MISSING'}]
    minimal = result['clusters'][0]
    assert minimal['clusterArn'] == arn and 'tags' not in minimal and 'settings' not in minimal and 'configuration' not in minimal
    full = api.describe_clusters(clusters=[arn], include=['TAGS', 'SETTINGS', 'CONFIGURATIONS', 'STATISTICS', 'ATTACHMENTS'])['clusters'][0]
    assert full['tags'] == [{'key': 'env', 'value': 'dev'}]
    assert full['configuration']['executeCommandConfiguration']['logging'] == 'NONE'
    assert full['attachments'] == [] and len(full['statistics']) == 8
    api.update_cluster_settings(cluster=arn, settings=[{'name': 'containerInsights', 'value': 'enhanced'}])
    updated = api.update_cluster(cluster='application', serviceConnectDefaults={'namespace': 'local.example'})['cluster']
    namespace = updated['serviceConnectDefaults']['namespace']
    assert namespace.startswith('arn:aws:servicediscovery:us-east-1:000000000000:namespace/')
    api.put_cluster_capacity_providers(cluster=arn, capacityProviders=['FARGATE', 'FARGATE_SPOT'], defaultCapacityProviderStrategy=[{'capacityProvider': 'FARGATE', 'base': 1, 'weight': 1}, {'capacityProvider': 'FARGATE_SPOT', 'weight': 2}])
    api.tag_resource(resourceArn=arn, tags=[{'key': 'env', 'value': 'staging'}, {'key': 'owner', 'value': 'dev'}])
    api.untag_resource(resourceArn=arn, tagKeys=['owner'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key': 'env', 'value': 'staging'}]
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        assert other.describe_clusters(clusters=[arn])['clusters'] == []
        with pytest.raises(ClientError): other.tag_resource(resourceArn=arn, tags=[{'key': 'bad'}])
    process.kill(); process.wait(timeout=15); start(emulator)
    restored = api.describe_clusters(clusters=[arn], include=['SETTINGS', 'CONFIGURATIONS'])['clusters'][0]
    assert restored['settings'] == [{'name': 'containerInsights', 'value': 'enhanced'}]
    assert restored['configuration'] == first['configuration']
    assert restored['serviceConnectDefaults']['namespace'] == namespace
    assert len(restored['defaultCapacityProviderStrategy']) == 2
    assert api.delete_cluster(cluster=arn)['cluster']['status'] == 'INACTIVE'
    assert api.list_clusters()['clusterArns'] == []
    assert api.describe_clusters(clusters=[arn])['clusters'][0]['status'] == 'INACTIVE'
    assert api.create_cluster(clusterName='application')['cluster']['status'] == 'ACTIVE'


def test_cluster_pagination_tokens_and_invalid_requests_are_atomic(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    for name in ['a', 'b', 'c']: api.create_cluster(clusterName=name)
    page = api.list_clusters(maxResults=1)
    assert page['clusterArns'][0].endswith('/a')
    assert api.list_clusters(maxResults=2, nextToken=page['nextToken'])['clusterArns'] == [f'arn:aws:ecs:us-east-1:000000000000:cluster/{n}' for n in ['b', 'c']]
    with pytest.raises(ClientError): client(endpoint, region='eu-west-1').list_clusters(nextToken=page['nextToken'])
    with pytest.raises(ClientError): api.list_task_definitions(nextToken=page['nextToken'])
    for kwargs in [dict(settings=[{'name': 'wrong', 'value': 'enabled'}]), dict(settings=[{'name': 'containerInsights', 'value': 'typo'}]), dict(tags=[{'key': 'same'}, {'key': 'same'}]), dict(capacityProviders=['missing']), dict(capacityProviders=['FARGATE'], defaultCapacityProviderStrategy=[{'capacityProvider': 'FARGATE', 'weight': 0}])]:
        with pytest.raises(ClientError): api.create_cluster(clusterName='invalid', **kwargs)
    assert len(api.list_clusters()['clusterArns']) == 3
    raw = requests.post(endpoint, headers={'x-amz-target': 'AmazonEC2ContainerServiceV20141113.CreateCluster'}, json=['bad'], timeout=5)
    assert raw.status_code == 400
    assert len(api.list_clusters()['clusterArns']) == 3
    with pytest.raises(ClientError): api.describe_clusters(clusters=['a'], include=['WRONG'])
    raw = requests.post(endpoint, headers={'x-amz-target': 'AmazonEC2ContainerServiceV20141113.ListClusters'}, json={'maxResults': 0}, timeout=5)
    assert raw.status_code == 400 and raw.headers['content-type'] == 'application/x-amz-json-1.1'


def test_definition_revisions_tags_numeric_order_families_and_deleted_revision_retention(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    revisions = [definition(api, tags=[{'key': 'revision', 'value': str(i)}]) for i in range(1, 13)]
    assert [v['revision'] for v in revisions] == list(range(1, 13))
    arn = revisions[-1]['taskDefinitionArn']
    assert api.describe_task_definition(taskDefinition='app')['taskDefinition'] == revisions[-1]
    assert 'tags' not in api.describe_task_definition(taskDefinition=arn)
    assert api.describe_task_definition(taskDefinition=arn, include=['TAGS'])['tags'] == [{'key': 'revision', 'value': '12'}]
    api.tag_resource(resourceArn=arn, tags=[{'key': 'owner', 'value': 'local'}])
    api.untag_resource(resourceArn=arn, tagKeys=['revision'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == [{'key': 'owner', 'value': 'local'}]
    assert api.list_task_definitions(familyPrefix='app', sort='DESC', maxResults=3)['taskDefinitionArns'] == [v['taskDefinitionArn'] for v in reversed(revisions[-3:])]
    token = api.list_task_definitions(familyPrefix='app', maxResults=10)['nextToken']
    assert api.list_task_definitions(familyPrefix='app', nextToken=token)['taskDefinitionArns'] == [v['taskDefinitionArn'] for v in revisions[10:]]
    with pytest.raises(ClientError): api.list_task_definitions(familyPrefix='other', nextToken=token)
    definition(api, family='application')
    assert len(api.list_task_definitions(familyPrefix='app')['taskDefinitionArns']) == 12
    assert api.list_task_definition_families(familyPrefix='app')['families'] == ['app', 'application']
    api.deregister_task_definition(taskDefinition='app:12')
    assert api.describe_task_definition(taskDefinition='app')['taskDefinition']['revision'] == 11
    assert api.describe_task_definition(taskDefinition=arn)['taskDefinition']['status'] == 'INACTIVE'
    assert api.list_task_definition_families(status='INACTIVE')['families'] == []
    for value in revisions[:-1]: api.deregister_task_definition(taskDefinition=value['taskDefinitionArn'])
    assert api.list_task_definition_families(status='INACTIVE')['families'] == ['app']
    assert api.list_task_definition_families()['families'] == ['app', 'application']
    assert api.delete_task_definitions(taskDefinitions=['application:1'])['failures'][0]['reason'] == 'CLIENT_ERROR'
    for group in [revisions[:10], revisions[10:]]:
        response = api.delete_task_definitions(taskDefinitions=[v['taskDefinitionArn'] for v in group])
        assert len(response['taskDefinitions']) == len(group) and response['failures'] == []
    with pytest.raises(ClientError): api.describe_task_definition(taskDefinition=arn)
    process.kill(); process.wait(timeout=15); start(emulator)
    assert definition(api)['revision'] == 13
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError): other.describe_task_definition(taskDefinition=arn)
        assert definition(other)['revision'] == 1


def test_fargate_definition_defaults_unit_conversion_and_roundtrip(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    value = definition(api, networkMode='awsvpc', cpu='.5 vCPU', memory='1 GB', requiresCompatibilities=['FARGATE'], runtimePlatform={'cpuArchitecture': 'ARM64', 'operatingSystemFamily': 'LINUX'}, ephemeralStorage={'sizeInGiB': 30}, taskRoleArn='arn:aws:iam::000000000000:role/app', volumes=[{'name': 'scratch'}], containerDefinitions=[{'name': 'app', 'image': 'example:1', 'portMappings': [{'containerPort': 8080, 'name': 'http', 'appProtocol': 'http'}], 'environment': [{'name': 'MODE', 'value': 'dev'}], 'mountPoints': [{'sourceVolume': 'scratch', 'containerPath': '/data', 'readOnly': False}], 'dockerLabels': {'component': 'worker'}, 'healthCheck': {'command': ['CMD-SHELL', 'true'], 'interval': 5, 'timeout': 2, 'retries': 3}}])
    assert value['cpu'] == '512' and value['memory'] == '1024'
    assert value['compatibilities'] == ['EC2', 'FARGATE']
    container = value['containerDefinitions'][0]
    assert container['essential'] is True and container['cpu'] == 0
    assert container['portMappings'][0] == {'containerPort': 8080, 'hostPort': 8080, 'protocol': 'tcp', 'name': 'http', 'appProtocol': 'http'}
    assert container['dockerLabels'] == {'component': 'worker'}
    assert api.describe_task_definition(taskDefinition=value['taskDefinitionArn'])['taskDefinition'] == value


@pytest.mark.parametrize('change', [
    {'containerDefinitions': [{'name': 'app', 'image': 'x', 'versionConsistency': 'wrong'}]},
    {'networkMode': 'awsvpc', 'cpu': '256', 'memory': '512', 'requiresCompatibilities': ['FARGATE'], 'containerDefinitions': [{'name': 'app', 'image': 'x', 'privileged': True}]},
    {'containerDefinitions': [{'name': 'a', 'image': 'x'}, {'name': 'b', 'image': 'x', 'dependsOn': [{'containerName': 'a', 'condition': 'SUCCESS'}]}]},
    {'containerDefinitions': [{'name': 'a', 'image': 'x'}, {'name': 'b', 'image': 'x', 'dependsOn': [{'containerName': 'a', 'condition': 'HEALTHY'}]}]},
    {'networkMode': 'wrong'}, {'cpu': '0'}, {'cpu': '0.1 vCPU'},
    {'networkMode': 'bridge', 'cpu': '256', 'memory': '512', 'requiresCompatibilities': ['FARGATE']},
    {'networkMode': 'awsvpc', 'cpu': '256', 'memory': '8192', 'requiresCompatibilities': ['FARGATE']},
    {'runtimePlatform': {'cpuArchitecture': 'wrong'}}, {'ephemeralStorage': {'sizeInGiB': 201}},
    {'containerDefinitions': [{'name': 'app', 'image': 'x', 'essential': False}]},
    {'containerDefinitions': [{'name': 'app', 'image': 'x'}, {'name': 'app', 'image': 'y'}]},
    {'containerDefinitions': [{'name': 'a', 'image': 'x', 'dependsOn': [{'containerName': 'b', 'condition': 'START'}]}, {'name': 'b', 'image': 'x', 'dependsOn': [{'containerName': 'a', 'condition': 'START'}]}]},
    {'containerDefinitions': [{'name': 'app', 'image': 'x', 'memory': 64, 'memoryReservation': 128}]},
    {'networkMode': 'host', 'containerDefinitions': [{'name': 'app', 'image': 'x', 'portMappings': [{'containerPort': 80, 'hostPort': 8080}]}]},
])
def test_invalid_definitions_do_not_consume_revisions(emulator, change):
    _, endpoint, database = start(emulator)
    api = client(endpoint)
    with pytest.raises(ClientError): definition(api, **copy.deepcopy(change))
    assert definition(api)['revision'] == 1
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_task_definitions').fetchone()[0] == 1


def test_persisted_timestamp_keeps_precision_in_reduced_builds(emulator):
    import json
    from datetime import datetime, timezone
    _, endpoint, database = start(emulator)
    api = client(endpoint)
    definition(api)
    # This stored timestamp previously shifted by one microsecond in ECS-only builds.
    stamp = 1795714961.8501477
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute('SELECT document FROM ecs_task_definitions').fetchone()[0])
        document['registeredAt'] = stamp
        db.execute('UPDATE ecs_task_definitions SET document=?', (json.dumps(document),))
    assert api.describe_task_definition(taskDefinition='app')['taskDefinition']['registeredAt'] == datetime.fromtimestamp(stamp, timezone.utc)

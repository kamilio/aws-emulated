"""ECS SDK reads execute against synthetic metadata without launching tasks."""
import json

import pytest

from test_ecs_instances import register
from test_stepfunctions import client, finished, history, machine, service, start


@pytest.fixture
def catalog(emulator):
    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    api, ecs = client(endpoint), service(endpoint, 'ecs')
    tags = [{'key': 'owner.team', 'value': 'catalog'}]
    labels = {'lowercase': 'kept', 'com.example.MixedCase': 'also kept'}
    clusters, definitions, tasks = [], [], []
    for name in ['catalog-a', 'catalog-b']:
        clusters.append(ecs.create_cluster(clusterName=name, tags=tags)['cluster']['clusterArn'])
        definitions.append(ecs.register_task_definition(
            family=name, tags=tags,
            containerDefinitions=[{'name': 'worker', 'image': 'synthetic:unused',
                                   'memory': 64, 'dockerLabels': labels}],
        )['taskDefinition']['taskDefinitionArn'])
    instance = register(ecs, cluster=clusters[0], attributes=[{'name': 'ecs.capability.external'}])
    for _ in range(2):
        response = ecs.start_task(cluster=clusters[0], taskDefinition=definitions[0],
                                  containerInstances=[instance['containerInstanceArn']], tags=tags)
        assert response['failures'] == []
        arn = response['tasks'][0]['taskArn']
        assert ecs.submit_task_state_change(
            cluster=clusters[0], task=arn, status='STOPPED',
            containers=[{'containerName': 'worker', 'status': 'STOPPED', 'exitCode': 0}],
        )['acknowledgment']
        tasks.append(arn)
    tasks.sort()
    return api, clusters, definitions, tasks, labels


@pytest.mark.parametrize('action,key', [
    ('listTasks', 'TaskArns'),
    ('listClusters', 'ClusterArns'),
    ('listTaskDefinitions', 'TaskDefinitionArns'),
    ('listTaskDefinitionFamilies', 'Families'),
])
def test_sdk_ecs_listing_pagination(catalog, action, key):
    api, clusters, definitions, tasks, _ = catalog
    parameters = {'MaxResults': 1}
    if action == 'listTasks':
        parameters.update(Cluster=clusters[0], DesiredStatus='STOPPED', Family='catalog-a')
    expected = {'TaskArns': tasks, 'ClusterArns': clusters,
                'TaskDefinitionArns': definitions, 'Families': ['catalog-a', 'catalog-b']}[key]
    resource = 'arn:aws:states:::aws-sdk:ecs:' + action
    arn = machine(api, {
        'First': {'Type': 'Task', 'Resource': resource, 'Parameters': parameters,
                  'ResultPath': '$.first', 'Next': 'Second'},
        'Second': {'Type': 'Task', 'Resource': resource,
                   'Parameters': {**parameters, 'NextToken.$': '$.first.NextToken'},
                   'ResultPath': '$.second', 'End': True},
    })['stateMachineArn']
    execution = start(api, arn)
    output = json.loads(finished(api, execution)['output'])
    assert output['first'][key] == expected[:1]
    assert output['first']['NextToken']
    assert output['second'][key] == expected[1:]
    assert 'NextToken' not in output['second']
    assert sum(event['type'] == 'TaskSucceeded' for event in history(api, execution)) == 2


def test_sdk_ecs_describe_and_tags_preserve_nested_values(catalog):
    api, clusters, definitions, tasks, labels = catalog
    arn = machine(api, {
        'Tasks': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:describeTasks',
                  'Parameters': {'Cluster.$': '$.cluster', 'Tasks.$': '$.tasks', 'Include': ['TAGS']},
                  'ResultPath': '$.describedTasks', 'Next': 'Clusters'},
        'Clusters': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:describeClusters',
                     'Parameters': {'Clusters.$': '$.clusters', 'Include': ['TAGS']},
                     'ResultPath': '$.describedClusters', 'Next': 'Definition'},
        'Definition': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:describeTaskDefinition',
                       'Parameters': {'TaskDefinition.$': '$.definition', 'Include': ['TAGS']},
                       'ResultPath': '$.describedDefinition', 'Next': 'Tags'},
        'Tags': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:listTagsForResource',
                 'Parameters': {'ResourceArn.$': '$.definition'},
                 'ResultPath': '$.tags', 'End': True},
    })['stateMachineArn']
    execution = start(api, arn, {'cluster': clusters[0], 'clusters': clusters,
                                 'definition': definitions[0], 'tasks': tasks})
    output = json.loads(finished(api, execution)['output'])
    expected_tags = [{'Key': 'owner.team', 'Value': 'catalog'}]
    assert output['describedTasks']['Failures'] == []
    assert [task['TaskArn'] for task in output['describedTasks']['Tasks']] == tasks
    for task in output['describedTasks']['Tasks']:
        assert task['Tags'] == expected_tags
        assert task['Containers'][0]['ExitCode'] == 0
    assert output['describedClusters']['Failures'] == []
    assert [cluster['ClusterArn'] for cluster in output['describedClusters']['Clusters']] == clusters
    assert all(cluster['Tags'] == expected_tags for cluster in output['describedClusters']['Clusters'])
    definition = output['describedDefinition']['TaskDefinition']
    assert definition['TaskDefinitionArn'] == definitions[0]
    assert definition['ContainerDefinitions'][0]['DockerLabels'] == labels
    assert output['describedDefinition']['Tags'] == expected_tags
    assert output['tags']['Tags'] == expected_tags
    assert sum(event['type'] == 'TaskSucceeded' for event in history(api, execution)) == 4


@pytest.mark.parametrize('action,parameters,error', [
    ('listTasks', {'Cluster': 'missing'}, 'Ecs.ClusterNotFoundException'),
    ('describeTaskDefinition', {'TaskDefinition': 'missing'}, 'Ecs.ClientException'),
    ('listClusters', {'MaxResults': 0}, 'Ecs.InvalidParameterException'),
])
def test_sdk_ecs_errors_are_caught_with_sdk_prefix(emulator, action, parameters, error):
    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    api = client(endpoint)
    arn = machine(api, {
        'Read': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:' + action,
                 'Parameters': parameters, 'Next': 'Unexpected',
                 'Catch': [{'ErrorEquals': [error], 'Next': 'Caught'}]},
        'Unexpected': {'Type': 'Fail', 'Error': 'ExpectedEcsError'},
        'Caught': {'Type': 'Pass', 'End': True},
    })['stateMachineArn']
    execution = start(api, arn)
    output = json.loads(finished(api, execution)['output'])
    assert output['Error'] == error
    assert output['Cause']
    failures = [event for event in history(api, execution) if event['type'] == 'TaskFailed']
    assert len(failures) == 1
    assert failures[0]['taskFailedEventDetails']['error'] == error


def test_ecs_sdk_read_resources_match_model(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    model = service(endpoint, 'ecs').meta.service_model
    states = {}
    for name in model.operation_names:
        if not name.startswith(('List', 'Get', 'Describe')) or name == 'DescribeExpressGatewayService':
            continue
        if states:
            states[next(reversed(states))]['Next'] = name
        states[name] = {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:' + name[0].lower() + name[1:]}
    states[next(reversed(states))]['End'] = True
    definition = json.dumps({'StartAt': next(iter(states)), 'States': states})
    assert api.validate_state_machine_definition(definition=definition)['result'] == 'OK'


def test_ecs_sdk_tags_and_instance_discovery(catalog):
    api, clusters, _, _, _ = catalog
    cluster = clusters[0]
    arn = machine(api, {
        'Tag': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:tagResource',
                'Parameters': {'ResourceArn': cluster, 'Tags': [{'Key': 'job.type', 'Value': 'cleanup'}]},
                'Next': 'Untag'},
        'Untag': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:untagResource',
                  'Parameters': {'ResourceArn': cluster, 'TagKeys': ['owner.team']}, 'Next': 'Tags'},
        'Tags': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:listTagsForResource',
                 'Parameters': {'ResourceArn': cluster}, 'Next': 'List'},
        'List': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:listContainerInstances',
                 'Parameters': {'Cluster': cluster}, 'ResultPath': '$.list', 'Next': 'Describe'},
        'Describe': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:describeContainerInstances',
                     'Parameters': {'Cluster': cluster, 'ContainerInstances.$': '$.list.ContainerInstanceArns'},
                     'ResultPath': '$.instances', 'End': True},
    })['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output['Tags'] == [{'Key': 'job.type', 'Value': 'cleanup'}]
    assert len(output['instances']['ContainerInstances']) == 1
    assert output['instances']['ContainerInstances'][0]['ContainerInstanceArn'] == output['list']['ContainerInstanceArns'][0]


def read_catalog(api, requests):
    states = {}
    for action, parameters in requests.items():
        if states:
            states[next(reversed(states))]['Next'] = action
        states[action] = {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:ecs:' + action,
                          'Parameters': parameters, 'ResultPath': '$.' + action}
    states[action]['End'] = True
    arn = machine(api, states)['stateMachineArn']
    return json.loads(finished(api, start(api, arn))['output'])


def test_ecs_sdk_service_revision_and_deployment(emulator):
    from test_ecs_services import settled

    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    api, ecs = client(endpoint), service(endpoint, 'ecs')
    ecs.create_cluster(clusterName='app')
    definition = ecs.register_task_definition(family='worker', containerDefinitions=[
        {'name': 'job', 'image': 'local:unused', 'memory': 32}])['taskDefinition']['taskDefinitionArn']
    worker = ecs.create_service(cluster='app', serviceName='web', desiredCount=0,
                                taskDefinition=definition)['service']['serviceArn']
    settled(ecs)
    current = ecs.list_service_deployments(cluster='app', service='web')['serviceDeployments'][0]
    result = read_catalog(api, {
        'listServices': {'Cluster': 'app'},
        'describeServices': {'Cluster': 'app', 'Services.$': '$.listServices.ServiceArns'},
        'listServiceDeployments': {'Cluster': 'app', 'Service': 'web'},
        'describeServiceDeployments': {'ServiceDeploymentArns': [current['serviceDeploymentArn']]},
        'describeServiceRevisions': {'ServiceRevisionArns': [current['targetServiceRevisionArn']]},
        'listAccountSettings': {'EffectiveSettings': True},
        'listAttributes': {'Cluster': 'app', 'TargetType': 'container-instance'},
    })
    assert result['listServices']['ServiceArns'] == [worker]
    assert result['describeServices']['Services'][0]['ServiceArn'] == worker
    assert result['listServiceDeployments']['ServiceDeployments'][0]['ServiceDeploymentArn'] == current['serviceDeploymentArn']
    assert result['describeServiceDeployments']['ServiceDeployments'][0]['Status'] == 'SUCCESSFUL'
    assert result['describeServiceRevisions']['ServiceRevisions'][0]['TaskDefinition'] == definition
    assert result['listAccountSettings']['Settings']
    assert result['listAttributes']['Attributes'] == []


def test_ecs_sdk_daemon_inventory(emulator, tmp_path):
    from test_ecs_daemons import setup, wait

    _, endpoint, _, ecs, cluster, provider, definition, _ = setup(emulator, tmp_path)
    task = definition('v1')
    daemon = ecs.create_daemon(daemonName='telemetry', clusterArn=cluster, daemonTaskDefinitionArn=task,
                               capacityProviderArns=[provider], critical=False)
    identifier = daemon['daemonArn']
    revision = wait(lambda: ecs.describe_daemon(daemonArn=identifier)['daemon']['currentRevisions'])[0]['arn']
    result = read_catalog(client(endpoint), {
        'describeCapacityProviders': {'CapacityProviders': ['workers']},
        'listDaemonTaskDefinitions': {},
        'describeDaemonTaskDefinition': {'DaemonTaskDefinition': task},
        'listDaemons': {'ClusterArn': cluster},
        'describeDaemon': {'DaemonArn': identifier},
        'listDaemonDeployments': {'DaemonArn': identifier},
        'describeDaemonDeployments': {'DaemonDeploymentArns': [daemon['deploymentArn']]},
        'describeDaemonRevisions': {'DaemonRevisionArns': [revision]},
    })
    assert result['describeCapacityProviders']['CapacityProviders'][0]['CapacityProviderArn'] == provider
    assert result['listDaemonTaskDefinitions']['DaemonTaskDefinitions'][0]['Arn'] == task
    assert result['describeDaemonTaskDefinition']['DaemonTaskDefinition']['DaemonTaskDefinitionArn'] == task
    assert len(result['listDaemons']['DaemonSummariesList']) == 1
    assert result['describeDaemon']['Daemon']['CurrentRevisions'][0]['Arn'] == revision
    assert len(result['listDaemonDeployments']['DaemonDeployments']) == 1
    assert len(result['describeDaemonDeployments']['DaemonDeployments']) == 1
    assert result['describeDaemonRevisions']['DaemonRevisions'][0]['DaemonTaskDefinitionArn'] == task


def test_ecs_sdk_namespace_and_external_task_sets(emulator):
    from test_ecs_service_connect import setup, namespace, create, config

    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    ecs, cloudmap = setup(endpoint)
    ns = namespace(cloudmap, 'workers.local')
    server = create(ecs, 'server', config(ns['Arn']))
    ecs.create_service(cluster='app', serviceName='external', desiredCount=0,
                       deploymentController={'type': 'EXTERNAL'})
    group = ecs.create_task_set(cluster='app', service='external', taskDefinition='app',
                                scale={'value': 100})['taskSet']
    result = read_catalog(client(endpoint), {
        'listServicesByNamespace': {'Namespace': ns['Arn']},
        'describeTaskSets': {'Cluster': 'app', 'Service': 'external'},
    })
    assert result['listServicesByNamespace']['ServiceArns'] == [server['serviceArn']]
    assert result['describeTaskSets']['TaskSets'][0]['TaskSetArn'] == group['taskSetArn']


def test_ecs_sdk_gateway_catalog(emulator):
    from test_ecs_gateways import gateway
    from test_ecs_service_connect import setup

    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    ecs, _ = setup(endpoint)
    arn = gateway(ecs)['gatewayArn']
    ecs.associate_gateway_with_cluster(gateway=arn, cluster='app')
    ecs.create_service(cluster='app', serviceName='web', taskDefinition='app', desiredCount=0,
                       gatewayConnectors=[{'portName': 'http'}])
    result = read_catalog(client(endpoint), {
        'listGateways': {},
        'describeGateway': {'Gateway.$': '$.listGateways.Gateways[0].GatewayArn'},
        'listGatewayClusterAssociations': {'Cluster': 'app'},
        'listGatewayRoutes': {'Gateway': arn, 'Service': 'web'},
        'describeGatewayRoute': {'GatewayRouteArn.$': '$.listGatewayRoutes.GatewayRoutes[0].GatewayRouteArn'},
        'describeGatewayResources': {'Gateway': arn},
    })
    assert result['describeGateway']['Gateway']['GatewayArn'] == arn
    assert result['listGatewayClusterAssociations']['GatewayClusterAssociations'][0]['GatewayArn'] == arn
    route = result['describeGatewayRoute']['GatewayRoute']
    assert route['ServiceContainerPortName'] == 'http'
    resources = result['describeGatewayResources']['GatewayResources']['Resources']['HostSharedAlb']
    assert resources[0]['GatewayRouteArns'] == [route['GatewayRouteArn']]

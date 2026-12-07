import time

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start, definition


def service(api, name='web', **kwargs):
    return api.create_service(**dict(dict(cluster='app', serviceName=name, taskDefinition='app', desiredCount=0), **kwargs))['service']


def describe(api, name='web', cluster='app'):
    return api.describe_services(cluster=cluster, services=[name], include=['TAGS'])['services'][0]


def settled(api, name='web', cluster='app', inactive=False, timeout=150):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        doc = describe(api, name, cluster)
        if inactive:
            if doc['status'] == 'INACTIVE': return doc
        elif len(doc['deployments']) == 1 and doc['deployments'][0]['rolloutState'] == 'COMPLETED' and doc['runningCount'] == doc['desiredCount'] and doc['pendingCount'] == 0:
            arns = api.list_tasks(cluster=cluster, serviceName=name)['taskArns']
            tasks = api.describe_tasks(cluster=cluster, tasks=arns)['tasks'] if arns else []
            if len(tasks) == doc['desiredCount'] and all(t['lastStatus'] == 'RUNNING' and t.get('startedBy') == doc['deployments'][0]['id'] for t in tasks):
                return doc
        time.sleep(.1)
    raise AssertionError(doc)


def test_service_control_pagination_tags_isolation_restart_and_definition_retention(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint); api.create_cluster(clusterName='app'); original = definition(api)
    created = service(api, tags=[{'key': 'env', 'value': 'dev'}], clientToken='create')
    assert service(api, tags=[{'key': 'env', 'value': 'dev'}], clientToken='create')['serviceArn'] == created['serviceArn']
    with pytest.raises(ClientError): service(api, desiredCount=1)
    service(api, name='worker')
    page = api.list_services(cluster='app', maxResults=1)
    assert len(page['serviceArns']) == 1
    assert len(api.list_services(cluster='app', nextToken=page['nextToken'])['serviceArns']) == 1
    assert api.list_services(cluster='app', launchType='FARGATE')['serviceArns'] == []
    assert len(api.list_services(cluster='app', schedulingStrategy='REPLICA')['serviceArns']) == 2
    assert 'tags' not in api.describe_services(cluster='app', services=['web'])['services'][0]
    assert api.describe_services(cluster='app', services=['missing'])['failures'][0]['reason'] == 'MISSING'
    api.tag_resource(resourceArn=created['serviceArn'], tags=[{'key': 'env', 'value': 'staging'}, {'key': 'remove', 'value': 'x'}])
    api.untag_resource(resourceArn=created['serviceArn'], tagKeys=['remove'])
    assert api.list_tags_for_resource(resourceArn=created['serviceArn'])['tags'] == [{'key': 'env', 'value': 'staging'}]
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        other.create_cluster(clusterName='app')
        assert other.describe_services(cluster='app', services=[created['serviceArn']])['services'] == []
        with pytest.raises(ClientError): other.update_service(cluster='app', service=created['serviceArn'], desiredCount=0)
        with pytest.raises(ClientError): other.list_tags_for_resource(resourceArn=created['serviceArn'])
        with pytest.raises(ClientError): other.list_services(cluster='app', nextToken=page['nextToken'])
    with pytest.raises(ClientError) as error: api.delete_cluster(cluster='app')
    assert error.value.response['Error']['Code'] == 'ClusterContainsServicesException'
    api.deregister_task_definition(taskDefinition=original['taskDefinitionArn'])
    api.delete_task_definitions(taskDefinitions=[original['taskDefinitionArn']])
    assert api.describe_task_definition(taskDefinition=original['taskDefinitionArn'])['taskDefinition']['status'] == 'DELETE_IN_PROGRESS'
    process.kill(); process.wait(timeout=15); start(emulator)
    assert settled(api)['tags'] == [{'key': 'env', 'value': 'staging'}]
    assert api.describe_clusters(clusters=['app'])['clusters'][0]['activeServicesCount'] == 2
    # Existing services can retain and scale a definition awaiting deletion.
    api.update_service(cluster='app', service='web', desiredCount=0)
    for name in ['web', 'worker']:
        api.delete_service(cluster='app', service=name); settled(api, name, inactive=True)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try: api.describe_task_definition(taskDefinition=original['taskDefinitionArn'])
        except ClientError: break
        time.sleep(.1)
    else: raise AssertionError('Unreferenced definition was retained')
    assert api.list_services(cluster='app')['serviceArns'] == []
    definition(api)
    assert service(api)['serviceArn'] == created['serviceArn']
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)
    api.delete_cluster(cluster='app')


@pytest.mark.parametrize('changes', [
    {'desiredCount': -1}, {'desiredCount': 10001}, {'schedulingStrategy': 'DAEMON'},
    {'deploymentController': {'type': 'CODE_DEPLOY'}},
    {'deploymentConfiguration': {'minimumHealthyPercent': 101}},
    {'deploymentConfiguration': {'maximumPercent': 99}},
    {'deploymentConfiguration': {'deploymentCircuitBreaker': {'enable': True, 'rollback': True}}},
    {'loadBalancers': [{'targetGroupArn': 'arn:aws:elasticloadbalancing:us-east-1:000000000000:targetgroup/x/1', 'containerName': 'web', 'containerPort': 80}]},
    {'propagateTags': 'BAD'}, {'enableExecuteCommand': True}, {'launchType': 'FARGATE'},
])
def test_unsupported_service_settings_fail_atomically(emulator, changes):
    _, endpoint, _ = start(emulator)
    api = client(endpoint); api.create_cluster(clusterName='app'); definition(api)
    with pytest.raises(ClientError): service(api, **changes)
    assert api.list_services(cluster='app')['serviceArns'] == []
    service(api); before = settled(api)
    if not {'schedulingStrategy', 'launchType'}.intersection(changes):
        with pytest.raises(ClientError): api.update_service(cluster='app', service='web', **changes)
        assert describe(api) == before
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


def test_deployment_history_filters_revisions_scope_and_restart(emulator):
    from datetime import timedelta
    process, endpoint, _ = start(emulator)
    api = client(endpoint); api.create_cluster(clusterName='app'); first = definition(api)
    service(api); settled(api)
    initial = api.list_service_deployments(cluster='app', service='web')['serviceDeployments'][0]
    assert initial['status'] == 'SUCCESSFUL'
    historic = api.describe_service_deployments(serviceDeploymentArns=[initial['serviceDeploymentArn']])['serviceDeployments'][0]
    assert historic['targetServiceRevision']['requestedTaskCount'] == 0
    second = definition(api)
    api.update_service(cluster='app', service='web', taskDefinition=second['taskDefinitionArn'])
    settled(api)
    page = api.list_service_deployments(cluster='app', service='web', maxResults=1)
    latest = page['serviceDeployments'][0]
    assert latest['serviceDeploymentArn'] != initial['serviceDeploymentArn']
    assert api.list_service_deployments(cluster='app', service='web', nextToken=page['nextToken'])['serviceDeployments'][0] == initial
    assert api.list_service_deployments(cluster='app', service='web', status=['IN_PROGRESS'])['serviceDeployments'] == []
    assert len(api.list_service_deployments(cluster='app', service='web', status=['SUCCESSFUL'])['serviceDeployments']) == 2
    assert api.list_service_deployments(cluster='app', service='web', createdAt={'after': latest['createdAt'] + timedelta(seconds=1)})['serviceDeployments'] == []
    assert api.list_service_deployments(cluster='app', service='web', createdAt={'before': initial['createdAt'] - timedelta(seconds=1)})['serviceDeployments'] == []
    with pytest.raises(ClientError): api.list_service_deployments(cluster='app', service='web', nextToken=page['nextToken'], status=['SUCCESSFUL'])
    revision = api.describe_service_revisions(serviceRevisionArns=[initial['targetServiceRevisionArn']])['serviceRevisions'][0]
    assert revision['taskDefinition'] == first['taskDefinitionArn']
    assert api.describe_service_revisions(serviceRevisionArns=[latest['targetServiceRevisionArn']])['serviceRevisions'][0]['taskDefinition'] == second['taskDefinitionArn']
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        assert other.describe_service_deployments(serviceDeploymentArns=[initial['serviceDeploymentArn']])['failures'][0]['reason'] == 'MISSING'
        assert other.describe_service_revisions(serviceRevisionArns=[initial['targetServiceRevisionArn']])['serviceRevisions'] == []
    process.kill(); process.wait(timeout=15); start(emulator)
    assert api.describe_service_deployments(serviceDeploymentArns=[initial['serviceDeploymentArn']])['serviceDeployments'][0] == historic
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)
    assert len(api.list_service_deployments(cluster='app', service='web')['serviceDeployments']) == 2


def test_new_deployment_timestamps_remain_after_request_start_at_sdk_precision(emulator):
    import http.client
    import json
    import time
    from decimal import Decimal
    from urllib.parse import urlsplit

    _, endpoint, _ = start(emulator)
    api = client(endpoint); api.create_cluster(clusterName='app'); definition(api)
    address = urlsplit(endpoint)
    connection = http.client.HTTPConnection(address.hostname, address.port, timeout=5)
    try:
        # Keep the connection warm: the local deployment can otherwise be hidden
        # by the Go SDK's millisecond truncation of CreatedAt. Terraform compares
        # this time with its request start to decide whether to wait for health.
        connection.request('GET', '/health'); connection.getresponse().read()
        for index in range(20):
            action = 'CreateService' if index == 0 else 'UpdateService'
            request = {'cluster': 'app', 'desiredCount': 0, 'taskDefinition': 'app'}
            request['serviceName' if index == 0 else 'service'] = 'timing'
            if index: request['forceNewDeployment'] = True
            body = json.dumps(request)
            before = time.time_ns()
            connection.request('POST', '/', body, {'Content-Type': 'application/x-amz-json-1.1', 'X-Amz-Target': 'AmazonEC2ContainerServiceV20141113.' + action})
            response = connection.getresponse(); document = json.loads(response.read())
            assert response.status == 200, document
            created = document['service']['deployments'][0]['createdAt']
            sdk_milliseconds = int(Decimal.from_float(created) * 1000)
            assert sdk_milliseconds * 1_000_000 > before, (before, created)
    finally:
        connection.close()


def test_zero_capacity_retains_definition_but_scale_up_checks_runtime(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    api.create_cluster(clusterName='app')
    definition(api, cpu='512', memory='1024', pidMode='task', containerDefinitions=[
        {'name': 'setup', 'image': 'local/setup:latest', 'essential': False, 'memory': 64},
        {'name': 'runtime', 'image': 'local/runtime:latest', 'memory': 64},
    ])
    created = service(api)
    assert created['desiredCount'] == 0
    assert settled(api)['runningCount'] == 0
    with pytest.raises(ClientError, match='ECS task execution with pidMode'):
        api.update_service(cluster='app', service='web', desiredCount=1)
    assert describe(api)['desiredCount'] == 0
    assert api.list_tasks(cluster='app')['taskArns'] == []


def test_service_counts_follow_observed_tasks_while_scheduler_is_waiting(emulator):
    import json
    import sqlite3

    _, endpoint, database = start(emulator)
    api = client(endpoint)
    cluster = api.create_cluster(clusterName='app')['cluster']['clusterArn']
    definition(api)
    created = service(api)
    settled(api)
    # Hold reconciliation as during a slow native operation. The API must not
    # retain zero counters after RunTask or a container observation commits.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ecs_services SET internal=json_set(internal,'$.retryAt',?)", (time.time() + 600,))
        for index, (status, account, region, owner) in enumerate([
            ('PENDING', '000000000000', 'us-east-1', created['serviceArn']),
            ('RUNNING', '000000000000', 'us-east-1', created['serviceArn']),
            ('STOPPED', '000000000000', 'us-east-1', created['serviceArn']),
            ('RUNNING', '111111111111', 'us-east-1', created['serviceArn']),
            ('PENDING', '000000000000', 'eu-west-1', created['serviceArn']),
            ('RUNNING', '000000000000', 'us-east-1', created['serviceArn'] + '-other'),
        ]):
            task = {'taskArn': cluster.replace(':cluster/', ':task/') + f'/{index:032x}',
                    'startedBy': created['deployments'][0]['id'], 'lastStatus': status}
            db.execute('INSERT INTO ecs_tasks VALUES (?,?,?,?,?,?)', (
                account, region, cluster, task['taskArn'], json.dumps(task), json.dumps({'serviceArn': owner})))
    observed = describe(api)
    assert (observed['runningCount'], observed['pendingCount']) == (1, 1)
    assert (observed['deployments'][0]['runningCount'], observed['deployments'][0]['pendingCount']) == (1, 1)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ecs_tasks SET document=json_set(document,'$.lastStatus','RUNNING') WHERE json_extract(document,'$.lastStatus')='PENDING'")
    observed = describe(api)
    assert (observed['runningCount'], observed['pendingCount']) == (2, 0)
    assert (observed['deployments'][0]['runningCount'], observed['deployments'][0]['pendingCount']) == (2, 0)

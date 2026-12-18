"""Agent reports update synthetic tasks without starting a container runtime."""
from datetime import datetime, timezone

import pytest
from botocore.exceptions import ClientError

from test_ecs import client, start
from test_ecs_instances import register


@pytest.fixture
def reported_task(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    api.create_cluster(clusterName='default')
    instance = register(api, attributes=[{'name': 'ecs.capability.external'}])
    definition = api.register_task_definition(family='agent-reports', networkMode='bridge',
        containerDefinitions=[{'name': 'web', 'image': 'agent-reports:fixture', 'memory': 64},
                              {'name': 'sidecar', 'image': 'agent-reports:fixture', 'memory': 32,
                               'essential': False}])['taskDefinition']['taskDefinitionArn']
    response = api.start_task(taskDefinition=definition,
        containerInstances=[instance['containerInstanceArn']])
    assert response['failures'] == []
    task = response['tasks'][0]
    assert task['lastStatus'] == 'PENDING'
    return process, api, task['taskArn'], instance['containerInstanceArn']


def test_task_reports_lifecycle_describe_list_and_restart(reported_task, emulator):
    process, api, arn, instance = reported_task
    stamp = datetime(2026, 12, 1, tzinfo=timezone.utc)
    report = dict(task=arn, status='RUNNING', pullStartedAt=stamp, pullStoppedAt=stamp,
                  containers=[{'containerName': 'web', 'status': 'RUNNING', 'runtimeId': 'runtime-web'},
                              {'containerName': 'sidecar', 'status': 'RUNNING'}])
    assert api.submit_task_state_change(**report)['acknowledgment']
    running = api.describe_tasks(tasks=[arn])['tasks'][0]
    assert running['lastStatus'] == running['desiredStatus'] == 'RUNNING'
    assert running['pullStartedAt'] == running['pullStoppedAt'] == stamp
    assert all(container['lastStatus'] == 'RUNNING' for container in running['containers'])
    assert api.list_tasks(containerInstance=instance)['taskArns'] == [arn]
    assert api.list_tasks(desiredStatus='STOPPED')['taskArns'] == []
    assert api.submit_task_state_change(**report)['acknowledgment']
    assert api.describe_tasks(tasks=[arn])['tasks'][0] == running
    process.kill()
    process.wait(timeout=15)
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    assert api.describe_tasks(tasks=[arn])['tasks'][0] == running
    stopped_report = dict(task=arn, status='STOPPED', reason='agent completed',
        executionStoppedAt=stamp,
        containers=[{'containerName': 'web', 'status': 'STOPPED', 'exitCode': 0},
                    {'containerName': 'sidecar', 'status': 'STOPPED', 'exitCode': 0}])
    assert api.submit_task_state_change(**stopped_report)['acknowledgment']
    stopped = api.describe_tasks(tasks=[arn])['tasks'][0]
    assert stopped['lastStatus'] == stopped['desiredStatus'] == 'STOPPED'
    assert stopped['stoppedReason'] == 'agent completed'
    assert stopped['executionStoppedAt'] == stamp
    assert all(container['exitCode'] == 0 for container in stopped['containers'])
    assert api.list_tasks()['taskArns'] == []
    assert api.list_tasks(containerInstance=instance, desiredStatus='STOPPED')['taskArns'] == [arn]
    assert api.submit_task_state_change(**stopped_report)['acknowledgment']
    assert api.describe_tasks(tasks=[arn])['tasks'][0] == stopped
    emulator.stop()
    start(emulator)
    assert api.describe_tasks(tasks=[arn])['tasks'][0] == stopped


def test_container_reports_preserve_fields_and_terminal_retries(reported_task):
    _, api, arn, _ = reported_task
    bindings = [{'bindIP': '127.0.0.1', 'containerPort': 8080, 'hostPort': 18080,
                 'protocol': 'tcp'}]
    report = dict(task=arn, containerName='web', status='RUNNING',
                  runtimeId='runtime-web', networkBindings=bindings)
    assert api.submit_container_state_change(**report)['acknowledgment']
    task = api.describe_tasks(tasks=[arn])['tasks'][0]
    web, sidecar = task['containers']
    assert web['lastStatus'] == 'RUNNING' and sidecar['lastStatus'] == 'PENDING'
    assert web['runtimeId'] == 'runtime-web' and web['networkBindings'] == bindings
    stopped_report = dict(task=arn, containerName='web', status='STOPPED', exitCode=17,
                          reason='application failed')
    assert api.submit_container_state_change(**stopped_report)['acknowledgment']
    stopped = api.describe_tasks(tasks=[arn])['tasks'][0]
    web = stopped['containers'][0]
    assert web['lastStatus'] == 'STOPPED' and web['exitCode'] == 17
    assert web['reason'] == 'application failed'
    assert web['runtimeId'] == 'runtime-web' and web['networkBindings'] == bindings
    assert api.submit_container_state_change(**stopped_report)['acknowledgment']
    assert api.describe_tasks(tasks=[arn])['tasks'][0] == stopped


def test_invalid_reports_are_atomic(reported_task):
    _, api, arn, _ = reported_task
    before = api.describe_tasks(tasks=[arn])['tasks'][0]
    reports = [
        {'task': arn, 'status': 'INVALID'},
        {'task': arn, 'status': 'RUNNING', 'containers': [
            {'containerName': 'web', 'status': 'RUNNING', 'runtimeId': 'must-not-stick'},
            {'containerName': 'missing', 'status': 'RUNNING'}]},
        {'task': arn, 'status': 'RUNNING', 'containers': [
            {'containerName': 'web', 'status': 'RUNNING'},
            {'containerName': 'sidecar', 'status': 'INVALID'}]},
        {'task': arn, 'status': 'RUNNING', 'containers': [
            {'containerName': 'web', 'status': 'RUNNING'},
            {'containerName': 'web', 'status': 'STOPPED'}]},
        {'task': 'missing', 'status': 'RUNNING'},
    ]
    for report in reports:
        with pytest.raises(ClientError):
            api.submit_task_state_change(**report)
        assert api.describe_tasks(tasks=[arn])['tasks'][0] == before
    for report in [
        {'containerName': 'missing', 'status': 'RUNNING'},
        {'containerName': 'web', 'status': 'INVALID'},
        {'containerName': 'web', 'status': 'RUNNING', 'networkBindings': [
            {'containerPort': 8080, 'hostPort': 18080, 'protocol': 'invalid'}]},
    ]:
        with pytest.raises(ClientError):
            api.submit_container_state_change(task=arn, **report)
        assert api.describe_tasks(tasks=[arn])['tasks'][0] == before


def test_stop_request_wins_and_completion_reaches_eventbridge_once(reported_task):
    import json
    from test_sns import client as service, queue, messages

    _, api, arn, _ = reported_task
    endpoint = api.meta.endpoint_url
    events, sqs = service(endpoint, 'events'), service(endpoint, 'sqs')
    url, target = queue(sqs, 'completed')
    events.put_rule(Name='completed', EventPattern=json.dumps({
        'source': ['aws.ecs'], 'detail-type': ['ECS Task State Change'],
        'detail': {'lastStatus': ['STOPPED']}}))
    events.put_targets(Rule='completed', Targets=[{'Id': 'queue', 'Arn': target}])
    api.submit_task_state_change(task=arn, status='RUNNING')
    api.stop_task(task=arn, reason='operator stop')
    api.submit_task_state_change(task=arn, status='RUNNING')
    assert api.describe_tasks(tasks=[arn])['tasks'][0]['lastStatus'] == 'STOPPING'
    for status in ['STOPPED', 'STOPPED', 'RUNNING']:
        api.submit_task_state_change(task=arn, status=status)
    stopped = api.describe_tasks(tasks=[arn])['tasks'][0]
    assert stopped['launchType'] == 'EXTERNAL'
    assert stopped['lastStatus'] == 'STOPPED'
    assert stopped['stoppedReason'] == 'operator stop'
    event = json.loads(messages(sqs, url)[0]['Body'])
    assert event['resources'] == [arn]
    assert event['detail']['version'] == stopped['version']
    assert event['detail']['stopCode'] == 'UserInitiated'
    assert event['detail']['stoppedAt'].endswith('Z')
    assert not sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages')


def test_external_and_local_instances_share_cluster_without_double_execution(emulator, tmp_path):
    from test_ecs_start_task import setup, wait

    _, _, _, api, definition, output, _ = setup(emulator, tmp_path)
    external = register(api, attributes=[{'name': 'ecs.capability.external'}])['containerInstanceArn']
    local = register(api)['containerInstanceArn']
    remote_only = api.register_task_definition(family='remote-only', networkMode='host',
        requiresCompatibilities=['EXTERNAL'],
        containerDefinitions=[{'name': 'remote', 'image': 'remote:fixture', 'memory': 32}])['taskDefinition']
    pending = api.start_task(taskDefinition=remote_only['taskDefinitionArn'],
                             containerInstances=[external])['tasks'][0]
    assert pending['launchType'] == 'EXTERNAL'
    tasks = api.start_task(taskDefinition=definition, containerInstances=[external, local])['tasks']
    remote, native = [task['taskArn'] for task in tasks]
    assert wait(api, [native])[0]['containers'][0]['exitCode'] == 0
    assert output.read_text() == 'default'
    with pytest.raises(ClientError) as error:
        api.submit_task_state_change(task=native, status='RUNNING')
    assert error.value.response['Error']['Code'] == 'InvalidParameterException'
    for arn in [pending['taskArn'], remote]:
        assert api.describe_tasks(tasks=[arn])['tasks'][0]['lastStatus'] == 'PENDING'
        api.submit_task_state_change(task=arn, status='STOPPED')


@pytest.mark.parametrize('kind', ['ECS Task State Change', 'ECS Container Instance State Change'])
def test_discovered_event_receiver_routes_state_envelope(reported_task, kind):
    import json
    import uuid
    import requests
    from test_sns import client as service, queue, messages

    _, api, arn, instance = reported_task
    endpoint = api.meta.endpoint_url
    events, sqs = service(endpoint, 'events'), service(endpoint, 'sqs')
    url, target = queue(sqs, 'forwarded')
    events.put_rule(Name='forwarded', EventPattern=json.dumps({'source': ['aws.ecs'],
                    'detail-type': [kind]}))
    events.put_targets(Rule='forwarded', Targets=[{'Id': 'queue', 'Arn': target}])
    task = api.describe_tasks(tasks=[arn])['tasks'][0]
    event = {'version': '0', 'id': str(uuid.uuid4()), 'source': 'aws.ecs',
             'detail-type': kind, 'region': 'us-east-1',
             'account': '000000000000', 'resources': [arn], 'time': '2026-12-01T10:00:00Z',
             'detail': {'taskArn': arn, 'clusterArn': task['clusterArn'], 'lastStatus': 'RUNNING'}}
    if kind == 'ECS Container Instance State Change':
        event['resources'] = [instance]
        event['detail'] = {'containerInstanceArn': instance, 'clusterArn': task['clusterArn'], 'status': 'ACTIVE'}
    response = requests.post(endpoint, headers={'x-amz-target': 'AwsEmulatedEvents.PutEcsHookEvent'},
                             json=event, timeout=5)
    assert response.ok, response.text
    assert json.loads(messages(sqs, url)[0]['Body'])['detail'] == event['detail']

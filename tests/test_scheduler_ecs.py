import json
import os
import time

import pytest

from test_ecs import definition
from test_ecs_runtime import runtime, app, docker, empty, wait as task_status
from test_scheduler import boot, config, error, execute, records, wait
from test_sns import client, messages, queue


def setup(emulator, monkeypatch):
    monkeypatch.setenv('DOCKER_HOST', 'unix:///unavailable/scheduler-test-docker.sock')
    process, endpoint, database = boot(emulator)
    ecs, api = client(endpoint, 'ecs'), client(endpoint, 'scheduler')
    cluster = ecs.create_cluster(clusterName='jobs')['cluster']['clusterArn']
    task = definition(ecs, tags=[{'key': 'component', 'value': 'job'}])['taskDefinitionArn']
    request = config('ecs', target=cluster)
    request['Target']['EcsParameters'] = {'TaskDefinitionArn': task, 'TaskCount': 2, 'Group': 'scheduled-jobs', 'PropagateTags': 'TASK_DEFINITION', 'Tags': [{'key': 'environment', 'value': 'local'}, {'key': 'component', 'value': 'scheduled'}]}
    request['Target']['Input'] = json.dumps({'containerOverrides': [{'name': 'web', 'environment': [{'name': 'SCHEDULE', 'value': '<aws.scheduler.schedule-arn>'}]}]})
    return process, endpoint, database, ecs, api, request


def tasks(database):
    return [json.loads(row[0]) for row in records(database, 'SELECT document FROM ecs_tasks ORDER BY arn')]


def test_scheduler_ecs_admission_rolls_back_partial_batch_and_survives_restart(emulator, monkeypatch):
    process, endpoint, database, ecs, api, request = setup(emulator, monkeypatch)
    # Fail the second insertion: neither task nor acknowledgement may commit.
    execute(database, "CREATE TRIGGER fail_second_task BEFORE INSERT ON ecs_tasks WHEN (SELECT count(*) FROM ecs_tasks)>0 BEGIN SELECT RAISE(FAIL,'injected task admission failure'); END")
    arn = api.create_schedule(**request)['ScheduleArn']
    wait(lambda: records(database, 'SELECT attempts FROM scheduler_deliveries WHERE attempts>0'))
    assert not tasks(database)
    execute(database, 'UPDATE scheduler_deliveries SET available=?', (time.time()+120,))
    process.kill(); process.wait(timeout=15)
    execute(database, 'DROP TRIGGER fail_second_task')
    boot(emulator)
    execute(database, 'UPDATE scheduler_deliveries SET available=?', (time.time()-1,))
    wait(lambda: len(tasks(database)) == 2)
    assert not records(database, 'SELECT * FROM scheduler_deliveries')
    admitted = tasks(database)
    for task in admitted:
        assert task['group'] == 'scheduled-jobs' and task['launchType'] == 'EC2'
        assert {v['key']: v['value'] for v in task['tags']} == {'component': 'scheduled', 'environment': 'local'}
        assert task['overrides']['containerOverrides'][0]['environment'] == [{'name': 'SCHEDULE', 'value': arn}]
    emulator.stop(); boot(emulator)
    assert [v['taskArn'] for v in tasks(database)] == [v['taskArn'] for v in admitted]
    assert not records(database, 'SELECT * FROM scheduler_deliveries')
    # Omitted Input must not inject Scheduler's default event as ECS overrides.
    request['Name'] = 'defaults'; request['Target'].pop('Input')
    api.create_schedule(**request)
    wait(lambda: len(tasks(database)) == 4)
    assert sum(v['overrides'] == {'containerOverrides': []} for v in tasks(database)) == 2


def test_scheduler_ecs_validation_and_failed_run_dead_letter_do_not_block_other_targets(emulator, monkeypatch):
    _, endpoint, database, ecs, api, request = setup(emulator, monkeypatch)
    for value in ['[]', 'null', '"not overrides"']:
        bad = dict(request, Target=dict(request['Target'], Input=value))
        error('ValidationException', api.create_schedule, **bad)
    for tags in [[{'key': 'same', 'value': 'a'}, {'key': 'same', 'value': 'b'}], [{'key': 'aws:reserved', 'value': 'x'}], [{'unexpected': 'map'}]]:
        bad = dict(request, Target=dict(request['Target'], EcsParameters=dict(request['Target']['EcsParameters'], Tags=tags)))
        error('ValidationException', api.create_schedule, **bad)
    sqs = client(endpoint, 'sqs')
    dead, dead_arn = queue(sqs, 'dead')
    request['Target'].update(RetryPolicy={'MaximumRetryAttempts': 0}, DeadLetterConfig={'Arn': dead_arn})
    request['Target']['Input'] = '{"containerOverrides":[{"name":"missing","command":["false"]}]}'
    api.create_schedule(**request)
    result = messages(sqs, dead)[0]
    failed_request = json.loads(result['Body'])
    assert failed_request['cluster'] == request['Target']['Arn']
    assert failed_request['overrides']['containerOverrides'][0]['name'] == 'missing'
    assert result['MessageAttributes']['ERROR_CODE']['StringValue'] == 'InvalidParameterException'
    assert not tasks(database)
    url, arn = queue(sqs, 'healthy')
    api.create_schedule(**config('healthy', target=arn))
    assert json.loads(messages(sqs, url)[0]['Body']) == {'hello': 'scheduled'}
    assert not records(database, 'SELECT * FROM scheduler_deliveries')


def test_scheduler_ecs_delivery_waits_for_module_restoration(emulator, monkeypatch):
    disabled = os.environ.get('AWS_MOCK_SCHEDULER_NO_ECS_BINARY')
    if not disabled:
        pytest.skip('Set AWS_MOCK_SCHEDULER_NO_ECS_BINARY to test module removal')
    process, endpoint, database, ecs, api, request = setup(emulator, monkeypatch)
    request['State'] = 'DISABLED'
    request['Target']['EcsParameters']['EnableECSManagedTags'] = True
    api.create_schedule(**request)
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=disabled)
    request['State'] = 'ENABLED'
    api.update_schedule(**request)
    wait(lambda: records(database, "SELECT id FROM scheduler_deliveries WHERE last_error LIKE 'ServiceDisabled:%'"))
    assert not tasks(database)
    assert records(database, 'SELECT attempts FROM scheduler_deliveries') == [(0,)]
    process.kill(); process.wait(timeout=15); boot(emulator)
    wait(lambda: len(tasks(database)) == 2)
    assert not records(database, 'SELECT * FROM scheduler_deliveries')
    assert all({'key': 'aws:ecs:clusterName', 'value': 'jobs'} in task['tags'] for task in tasks(database))


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Requires Docker and the official Lambda Python image')
def test_scheduler_launches_real_tasks_with_overrides_and_adopts_them_after_restart(runtime, emulator):
    process, endpoint, database, owner = runtime
    ecs, api = client(endpoint, 'ecs'), client(endpoint, 'scheduler')
    cluster = ecs.create_cluster(clusterName='app')['cluster']['clusterArn']
    task = app(ecs)
    request = config('native', target=cluster)
    request['Target']['EcsParameters'] = {'TaskDefinitionArn': task['taskDefinitionArn'], 'TaskCount': 2, 'EnableECSManagedTags': True, 'Tags': [{'key': 'source', 'value': 'schedule'}]}
    request['Target']['Input'] = json.dumps({'containerOverrides': [{'name': 'web', 'environment': [{'name': 'ENVIRONMENT', 'value': 'scheduled'}]}]})
    api.create_schedule(**request)
    arns = wait(lambda: ecs.list_tasks(cluster='app')['taskArns'])
    assert len(arns) == 2
    natives = {}
    for arn in arns:
        doc = task_status(ecs, arn, 'RUNNING')
        native = doc['containers'][0]['runtimeId']; natives[arn] = native
        result = docker('exec', native, 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())")
        assert json.loads(result)['environment'] == 'scheduled'
        assert {v['key']: v['value'] for v in doc['tags']} == {'source': 'schedule', 'aws:ecs:clusterName': 'app'}
    assert not records(database, 'SELECT * FROM scheduler_deliveries')
    process.kill(); process.wait(timeout=15); boot(emulator)
    for arn, native in natives.items():
        assert task_status(ecs, arn, 'RUNNING')['containers'][0]['runtimeId'] == native
    assert set(ecs.list_tasks(cluster='app')['taskArns']) == set(arns)
    api.delete_schedule(Name='native')
    for arn in arns: ecs.stop_task(cluster='app', task=arn)
    for arn in arns: task_status(ecs, arn, 'STOPPED')
    empty(owner)


@pytest.mark.parametrize('capacity', [False, True])
def test_scheduler_fargate_network_mapping_and_atomic_allocation(emulator, monkeypatch, capacity):
    import requests
    from test_ecs_network import app as fargate, network
    _, endpoint, database, ecs, api, request = setup(emulator, monkeypatch)
    if 'ec2' not in requests.get(endpoint+'/health', timeout=5).json()['services']:
        pytest.skip('Requires EC2 for awsvpc task admission')
    ec2 = client(endpoint, 'ec2')
    _, subnet, group = network(ec2)
    task = fargate(ecs)['taskDefinitionArn']
    parameters = request['Target']['EcsParameters']
    parameters.update(TaskDefinitionArn=task, PlatformVersion='1.4.0', NetworkConfiguration={'awsvpcConfiguration': {'Subnets': [subnet], 'SecurityGroups': [group], 'AssignPublicIp': 'ENABLED'}})
    if capacity:
        ecs.put_cluster_capacity_providers(cluster='jobs', capacityProviders=['FARGATE', 'FARGATE_SPOT'], defaultCapacityProviderStrategy=[])
        parameters['CapacityProviderStrategy'] = [{'capacityProvider': 'FARGATE', 'base': 1, 'weight': 0}, {'capacityProvider': 'FARGATE_SPOT', 'weight': 1}]
    else:
        parameters['LaunchType'] = 'FARGATE'
    execute(database, "CREATE TRIGGER fail_second_task BEFORE INSERT ON ecs_tasks WHEN (SELECT count(*) FROM ecs_tasks)>0 BEGIN SELECT RAISE(FAIL,'injected network allocation failure'); END")
    api.create_schedule(**request)
    wait(lambda: records(database, 'SELECT id FROM scheduler_deliveries WHERE attempts>0'))
    assert not tasks(database) and not ec2.describe_network_interfaces()['NetworkInterfaces']
    execute(database, 'DROP TRIGGER fail_second_task')
    execute(database, 'UPDATE scheduler_deliveries SET available=?', (time.time()-1,))
    wait(lambda: len(tasks(database)) == 2)
    admitted = tasks(database)
    assert all(v['launchType'] == 'FARGATE' and v['platformVersion'] == '1.4.0' for v in admitted)
    assert all(v['availabilityZone'] == 'us-east-1a' for v in admitted)
    if capacity:
        assert {v['capacityProviderName'] for v in admitted} == {'FARGATE', 'FARGATE_SPOT'}
    for row in records(database, 'SELECT internal FROM ecs_tasks'):
        native = json.loads(row[0])['network']
        assert native['subnet'] == subnet
    assert not records(database, 'SELECT * FROM scheduler_deliveries')

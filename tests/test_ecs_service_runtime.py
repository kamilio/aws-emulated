import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_ecs import client, start
from test_ecs_runtime import runtime, app, docker, wait, empty
from test_ecs_services import service, describe, settled

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS') != '1', reason='Set AWS_MOCK_TEST_ECS=1 with a reachable Docker daemon')


def running(api):
    arns = api.list_tasks(cluster='app', serviceName='web')['taskArns']
    return api.describe_tasks(cluster='app', tasks=arns, include=['TAGS'])['tasks'] if arns else []


def test_service_scales_rolls_replaces_failed_tasks_and_recovers_real_containers(runtime, emulator):
    process, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); first = app(api)
    created = service(api, desiredCount=2, propagateTags='SERVICE', tags=[{'key': 'env', 'value': 'dev'}])
    settled(api)
    tasks = running(api); old = {t['taskArn'] for t in tasks}
    assert len(old) == 2 and all(t['tags'] == created['tags'] for t in tasks)
    for task in tasks:
        native = task['containers'][0]['runtimeId']
        response = json.loads(docker('exec', native, 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())"))
        assert response['environment'] == 'original'
    with pytest.raises(ClientError): api.delete_service(cluster='app', service='web')
    second = app(api)
    api.update_service(cluster='app', service='web', taskDefinition=second['taskDefinitionArn'], deploymentConfiguration={'minimumHealthyPercent': 50, 'maximumPercent': 100})
    result = settled(api)
    assert result['taskDefinition'] == second['taskDefinitionArn']
    assert result['deployments'][0]['taskDefinition'] == second['taskDefinitionArn']
    tasks = running(api)
    assert len(tasks) == 2 and not old.intersection(t['taskArn'] for t in tasks)
    for arn in old:
        stopped = wait(api, arn, 'STOPPED')
        assert stopped['stopCode'] == 'ServiceSchedulerInitiated'
        assert stopped['stoppedReason'] == f"Scaling activity initiated by (deployment {created['deployments'][0]['id']})"
    # Deregistration/deletion must not break desired-count changes or replacement.
    api.deregister_task_definition(taskDefinition=second['taskDefinitionArn'])
    api.delete_task_definitions(taskDefinitions=[second['taskDefinitionArn']])
    api.update_service(cluster='app', service='web', desiredCount=3)
    settled(api)
    tasks = running(api); assert len(tasks) == 3
    victim = tasks[0]
    docker('kill', victim['containers'][0]['runtimeId'])
    wait(api, victim['taskArn'], 'STOPPED')
    settled(api)
    assert victim['taskArn'] not in {t['taskArn'] for t in running(api)}
    before = {t['taskArn']: t['containers'][0]['runtimeId'] for t in running(api)}
    process.kill(); process.wait(timeout=15); start(emulator)
    settled(api)
    assert {t['taskArn']: t['containers'][0]['runtimeId'] for t in running(api)} == before
    api.update_service(cluster='app', service='web', desiredCount=1)
    settled(api); assert len(running(api)) == 1
    api.delete_service(cluster='app', service='web', force=True)
    settled(api, inactive=True); empty(owner)
    assert running(api) == []
    api.delete_cluster(cluster='app')


def test_force_deployment_uses_new_service_tags_and_default_surge(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); app(api)
    created = service(api, desiredCount=1, propagateTags='SERVICE', tags=[{'key': 'env', 'value': 'one'}])
    settled(api); before = running(api)[0]
    api.tag_resource(resourceArn=created['serviceArn'], tags=[{'key': 'env', 'value': 'two'}])
    api.update_service(cluster='app', service='web', forceNewDeployment=True)
    settled(api); after = running(api)[0]
    assert before['taskArn'] != after['taskArn']
    assert after['tags'] == [{'key': 'env', 'value': 'two'}]
    assert wait(api, before['taskArn'], 'STOPPED')['tags'] == [{'key': 'env', 'value': 'one'}]
    api.update_service(cluster='app', service='web', desiredCount=0)
    settled(api); empty(owner)
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


def test_scheduler_request_replay_after_completion_write_failure_never_duplicates_tasks(runtime, emulator):
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); app(api)
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_service_completion BEFORE UPDATE OF internal ON ecs_services
            WHEN json_extract(OLD.internal,'$.pending.action')='RunTask'
                AND json_extract(NEW.internal,'$.pending') IS NULL
            BEGIN SELECT RAISE(FAIL,'injected service completion write failure'); END""")
    service(api, desiredCount=1)
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if 'injected service completion write failure' in database.with_name('server.log').read_text(): break
        time.sleep(.1)
    else: raise AssertionError('Scheduler did not reach the injected failure')
    arns = api.list_tasks(cluster='app', serviceName='web')['taskArns']
    assert len(arns) == 1
    wait(api, arns[0], 'RUNNING')
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_service_completion')
    start(emulator); settled(api)
    assert api.list_tasks(cluster='app', serviceName='web')['taskArns'] == arns
    assert len(docker('ps', '-aq', '--filter', 'label=aws-emulated.ecs.owner=' + owner).split()) == 1
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True); empty(owner)


def test_s3_only_build_preserves_service_history_and_running_containers(runtime, emulator):
    import boto3
    import requests
    binary = os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_S3_BINARY to test service feature switching')
    process, endpoint, database, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); app(api)
    service(api, desiredCount=1); settled(api)
    before = running(api)[0]
    history = api.list_service_deployments(cluster='app', service='web')['serviceDeployments']
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'s3': 'running'}
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    s3.create_bucket(Bucket='modular-service-data')
    s3.put_object(Bucket='modular-service-data', Key='hello', Body=b's3 only')
    assert s3.get_object(Bucket='modular-service-data', Key='hello')['Body'].read() == b's3 only'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ecs_services').fetchone()[0] == 1
        assert db.execute('SELECT count(*) FROM ecs_service_deployments').fetchone()[0] == 1
    assert json.loads(docker('inspect', before['containers'][0]['runtimeId']))[0]['State']['Running'] is True
    process.kill(); process.wait(timeout=15); start(emulator); settled(api)
    restored = running(api)[0]
    assert restored['taskArn'] == before['taskArn']
    assert restored['containers'][0]['runtimeId'] == before['containers'][0]['runtimeId']
    assert api.list_service_deployments(cluster='app', service='web')['serviceDeployments'] == history
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True); empty(owner)


def test_create_retry_cannot_reuse_a_service_name_while_it_is_draining(runtime):
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app'); app(api)
    request = dict(desiredCount=1, clientToken='draining')
    service(api, **request); settled(api)
    api.delete_service(cluster='app', service='web', force=True)
    with pytest.raises(ClientError) as error: service(api, **request)
    assert error.value.response['Error']['Code'] == 'InvalidParameterException'
    assert error.value.response['Error']['Message'] == 'Unable to Start a service that is still Draining.'
    settled(api, inactive=True); empty(owner)
    service(api, desiredCount=0); settled(api)
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


def test_standalone_group_and_started_by_cannot_spoof_service_ownership(runtime):
    from test_ecs import definition
    from test_ecs_runtime import IMAGE
    _, endpoint, _, owner = runtime
    api = client(endpoint); api.create_cluster(clusterName='app')
    definition(api, containerDefinitions=[{'name': 'worker', 'image': IMAGE,
        'entryPoint': ['python3', '-c'], 'command': ['import time;time.sleep(600)'],
        'memory': 64, 'stopTimeout': 1,
        'healthCheck': {'command': ['CMD', 'python3', '-c', 'pass'], 'interval': 5, 'timeout': 2, 'retries': 2}}])
    created = service(api, desiredCount=0)
    settled(api)
    standalone = api.run_task(cluster='app', taskDefinition='app', group='service:web',
        startedBy=created['deployments'][0]['id'])['tasks'][0]['taskArn']
    native = wait(api, standalone, 'RUNNING')['containers'][0]['runtimeId']
    assert api.list_tasks(cluster='app', serviceName='web')['taskArns'] == []
    assert api.list_tasks(cluster='app')['taskArns'] == [standalone]
    api.update_service(cluster='app', service='web', desiredCount=1)
    settled(api)
    owned = running(api)
    assert len(owned) == 1 and owned[0]['taskArn'] != standalone
    api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True)
    assert wait(api, standalone, 'RUNNING')['containers'][0]['runtimeId'] == native
    assert json.loads(docker('inspect', native))[0]['State']['Running']
    api.stop_task(cluster='app', task=standalone); wait(api, standalone, 'STOPPED'); empty(owner)

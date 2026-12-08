"""Failed rolling deployments stop retrying and can return to a completed revision."""
import os
import sqlite3
import time

import pytest

from test_discovered_logs import services
from test_ecs_native import native
from test_ecs import client, definition
from test_ecs_services import service, describe, settled


def failed(api, name='web', timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        doc = describe(api, name)
        if doc['deployments'][0]['rolloutState'] == 'FAILED':
            return doc
        time.sleep(.1)
    raise AssertionError(doc)


@pytest.fixture
def rejected_launches(emulator, tmp_path):
    process, endpoint, state = emulator('--docker', str(tmp_path/'missing-engine'))
    # Exercise an atomic RunTask rejection before any container can be created.
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_launch BEFORE INSERT ON ecs_tasks BEGIN SELECT RAISE(ABORT,'launch rejected'); END")
    return process, endpoint


def test_failed_launches_stop_persist_and_require_a_new_rollout(emulator, rejected_launches):
    process, endpoint = rejected_launches
    api = client(endpoint); api.create_cluster(clusterName='app'); definition(api)
    breaker = dict(enable=True, rollback=False)
    service(api, desiredCount=1, deploymentConfiguration={'deploymentCircuitBreaker':breaker})
    doc = failed(api)
    assert doc['deployments'][0]['failedTasks'] == 3
    assert doc['deploymentConfiguration']['deploymentCircuitBreaker'] == breaker
    process.terminate(); process.wait(timeout=30); emulator()
    assert failed(api)['deployments'][0]['id'] == doc['deployments'][0]['id']
    time.sleep(6)
    assert describe(api)['deployments'][0]['failedTasks'] == 3
    history = api.list_service_deployments(cluster='app',service='web')['serviceDeployments']
    detail = api.describe_service_deployments(serviceDeploymentArns=[history[0]['serviceDeploymentArn']])['serviceDeployments'][0]
    assert detail['status'] == 'STOPPED' and 'circuit breaker' in detail['statusReason']
    api.update_service(cluster='app', service='web', desiredCount=0, forceNewDeployment=True)
    recovered = settled(api)
    assert recovered['deployments'][0]['id'] != doc['deployments'][0]['id']
    api.delete_service(cluster='app',service='web'); settled(api,inactive=True)


def test_rollback_without_a_completed_revision_stops(rejected_launches):
    _, endpoint = rejected_launches
    api = client(endpoint); api.create_cluster(clusterName='app'); definition(api)
    service(api, desiredCount=1, deploymentConfiguration={'deploymentCircuitBreaker':dict(enable=True,rollback=True)})
    doc = failed(api)
    assert len(doc['deployments']) == 1 and doc['deployments'][0]['failedTasks'] == 3
    api.delete_service(cluster='app',service='web',force=True); settled(api,inactive=True)


def test_failed_rollback_stops_and_recreated_service_cannot_reuse_old_history(rejected_launches):
    _, endpoint = rejected_launches
    api = client(endpoint); api.create_cluster(clusterName='app'); good=definition(api)
    settings={'deploymentCircuitBreaker':dict(enable=True,rollback=True)}
    service(api,deploymentConfiguration=settings); settled(api)
    bad=definition(api)
    api.update_service(cluster='app',service='web',taskDefinition=bad['taskDefinitionArn'],desiredCount=1)
    doc=failed(api)
    assert doc['taskDefinition']==good['taskDefinitionArn']
    assert doc['deployments'][0]['failedTasks']==3
    assert sum(event['message']=='Rolling back to the last completed service revision' for event in doc['events'])==1
    api.delete_service(cluster='app',service='web',force=True); settled(api,inactive=True)
    service(api,taskDefinition=bad['taskDefinitionArn'],desiredCount=1,deploymentConfiguration=settings)
    recreated=failed(api)
    assert recreated['taskDefinition']==bad['taskDefinitionArn']
    assert not any('Rolling back' in event['message'] for event in recreated['events'])
    api.delete_service(cluster='app',service='web',force=True); settled(api,inactive=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires native ECS')
def test_native_failed_revision_rolls_back_to_healthy_tasks(native):
    _, endpoint, _, _, _ = native
    api = client(endpoint); api.create_cluster(clusterName='app')
    def revision(command):
        return definition(api, containerDefinitions=[dict(name='web',image='docker.io/library/alpine:3.21',
            entryPoint=['sh','-c'],command=[command],memory=64,stopTimeout=1,
            healthCheck=dict(command=['CMD','true'],interval=5,timeout=2,retries=2))])
    good = revision('exec sleep 600')
    service(api, desiredCount=1, deploymentConfiguration={'deploymentCircuitBreaker':dict(enable=True,rollback=True)})
    settled(api,timeout=900)
    bad = revision('exit 17')
    api.update_service(cluster='app',service='web',taskDefinition=bad['taskDefinitionArn'])
    deadline = time.monotonic()+600
    while time.monotonic()<deadline:
        doc = describe(api)
        if doc['taskDefinition'] == good['taskDefinitionArn'] and doc['deployments'][0]['rolloutState']=='COMPLETED':
            break
        time.sleep(.2)
    else: raise AssertionError(doc)
    assert doc['runningCount']==doc['desiredCount']==1
    histories=api.list_service_deployments(cluster='app',service='web')['serviceDeployments']
    details=api.describe_service_deployments(serviceDeploymentArns=[item['serviceDeploymentArn'] for item in histories])['serviceDeployments']
    assert any(item['status']=='STOPPED' and 'circuit breaker' in item.get('statusReason','') for item in details)
    api.delete_service(cluster='app',service='web',force=True); settled(api,inactive=True,timeout=180)


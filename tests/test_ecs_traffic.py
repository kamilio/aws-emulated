"""Traffic deployments retain source revisions through pauses, bakes and rollback."""
import json
import os
import time

import pytest
from botocore.exceptions import ClientError
from botocore.config import Config
import boto3

from test_discovered_logs import until, services
from test_ecs_balancers import app as web_revision
from test_ecs_services import settled, describe
from test_elbv2_ecs_traffic import setup, weights
from test_scheduler import execute, records
from test_sns import client


def prepare(emulator, strategy='CANARY', runtime=None, independent=None, **configuration):
    if independent:
        _, ec2_endpoint, _ = independent('ec2')
        elb_process, elb_endpoint, elb_database = independent('elasticloadbalancing')
        elb, _, reference, listeners, _, _ = setup((elb_process, elb_endpoint, elb_database, ec2_endpoint, None))
        process, endpoint, database = independent('ecs', '--docker', '/nonexistent/unused-docker')
    else:
        process, endpoint, database = emulator(*(runtime or ['--docker', '/nonexistent/unused-docker']))
        ec2_endpoint = endpoint
        elb, _, reference, listeners, _, _ = setup((process, endpoint, database, endpoint, emulator))
    ecs, ec2 = client(endpoint, 'ecs'), client(ec2_endpoint, 'ec2')
    ecs.create_cluster(clusterName='app')
    web_revision(ecs, label='original', image='docker.io/library/python:3.11-alpine')
    subnet = ec2.describe_subnets(Filters=[dict(Name='vpc-id', Values=[reference['vpc']])])['Subnets'][0]['SubnetId']
    group = ec2.describe_security_groups(Filters=[dict(Name='vpc-id', Values=[reference['vpc']])])['SecurityGroups'][0]['GroupId']
    config = dict(strategy=strategy, bakeTimeInMinutes=0, **configuration)
    if strategy == 'CANARY': config.setdefault('canaryConfiguration', dict(canaryPercent=5, canaryBakeTimeInMinutes=0))
    if strategy == 'LINEAR': config.setdefault('linearConfiguration', dict(stepPercent=40, stepBakeTimeInMinutes=0))
    service = ecs.create_service(cluster='app', serviceName='web', taskDefinition='app', desiredCount=0,
        launchType='FARGATE', networkConfiguration=dict(awsvpcConfiguration=dict(subnets=[subnet], securityGroups=[group])),
        loadBalancers=reference['bindings'], deploymentConfiguration=config)['service']
    return ecs, elb, reference, listeners, process, database, service


def deployment(ecs):
    service = describe(ecs)
    arn = service['serviceArn'].replace(':service/', ':service-deployment/') + '/' + service['deployments'][0]['id'].removeprefix('ecs-svc/')
    return ecs.describe_service_deployments(serviceDeploymentArns=[arn])['serviceDeployments'][0]


def paused(ecs, timeout=20):
    def check():
        doc = deployment(ecs)
        return doc if any(h['status'] == 'AWAITING_ACTION' for h in doc.get('lifecycleHookDetails', [])) else None
    return until(check, timeout=timeout)


def proceed(ecs, doc, action='CONTINUE'):
    hook = next(h for h in doc['lifecycleHookDetails'] if h['status'] == 'AWAITING_ACTION')
    return ecs.continue_service_deployment(serviceDeploymentArn=doc['serviceDeploymentArn'], hookId=hook['hookId'], action=action)


@pytest.mark.parametrize('strategy,expected', [('BLUE_GREEN', [1000]), ('CANARY', [50, 1000]), ('LINEAR', [400, 800, 1000])])
def test_pause_each_shift_restart_and_alternating_target_groups(emulator, strategy, expected):
    ecs, elb, ref, listeners, process, _, _ = prepare(emulator, strategy)
    settled(ecs)
    hooks = [dict(targetType='PAUSE', lifecycleStages=['PRE_PRODUCTION_TRAFFIC_SHIFT'])]
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(lifecycleHooks=hooks))
    seen = []
    previous = 0
    for index, weight in enumerate(expected):
        doc = paused(ecs)
        assert doc['targetServiceRevision']['requestedProductionTrafficWeight'] == previous / 10
        assert doc['targetServiceRevision']['requestedTestTrafficWeight'] == 100
        hook = doc['lifecycleHookDetails'][0]
        assert hook['hookId'] not in seen
        seen.append(hook['hookId'])
        assert doc['lifecycleStage'] == 'PRE_PRODUCTION_TRAFFIC_SHIFT'
        actual = weights(elb, listeners[0]['ListenerArn'])
        assert actual[ref['groups'][1]] == (previous if previous else 0)
        if index == 0:
            process.kill(); process.wait(timeout=15); emulator()
            assert paused(ecs)['lifecycleHookDetails'][0] == hook
        proceed(ecs, doc)
        with pytest.raises(ClientError): proceed(ecs, doc)
        until(lambda: weights(elb, listeners[0]['ListenerArn'])[ref['groups'][1]] == (1 if weight == 1000 else weight))
        previous = weight
    settled(ecs)
    assert deployment(ecs)['lifecycleStage'] == 'CLEAN_UP'
    # Next candidate uses the other group without putting both revisions together.
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(lifecycleHooks=[]))
    settled(ecs)
    assert weights(elb, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [1, 0]))


@pytest.mark.parametrize('action', ['hook', 'stop', 'timeout'])
def test_rollback_restores_source_and_history(emulator, action):
    ecs, elb, ref, listeners, _, database, _ = prepare(emulator)
    original = settled(ecs)
    hooks = [dict(targetType='PAUSE', lifecycleStages=['POST_PRODUCTION_TRAFFIC_SHIFT'],
                  timeoutConfiguration=dict(timeoutInMinutes=1, action='ROLLBACK'))]
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(lifecycleHooks=hooks))
    doc = paused(ecs)
    assert weights(elb, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [0, 1]))
    if action == 'hook': proceed(ecs, doc, action='ROLLBACK')
    elif action == 'stop': ecs.stop_service_deployment(serviceDeploymentArn=doc['serviceDeploymentArn'], stopType='ROLLBACK')
    else:
        execute(database, "UPDATE ecs_services SET internal=json_set(internal,'$.traffic.hooks[0].expiresAt',0)")
    until(lambda: weights(elb, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [1, 0])))
    assert settled(ecs)['deployments'][0]['id'] == original['deployments'][0]['id']
    result = ecs.describe_service_deployments(serviceDeploymentArns=[doc['serviceDeploymentArn']])['serviceDeployments'][0]
    assert result['status'] == 'ROLLBACK_SUCCESSFUL', result
    assert result['targetServiceRevision']['requestedProductionTrafficWeight'] == 0
    assert result['targetServiceRevision']['requestedTestTrafficWeight'] == 0
    assert result['sourceServiceRevisions'][0]['requestedProductionTrafficWeight'] == 100
    assert deployment(ecs)['targetServiceRevision']['requestedProductionTrafficWeight'] == 100
    assert result['rollback']['serviceRevisionArn'].endswith(original['deployments'][0]['id'].removeprefix('ecs-svc/'))
    with pytest.raises(ClientError): proceed(ecs, doc)


def test_fractional_canary_bake_survives_restart_and_multiple_hooks(emulator):
    ecs, elb, ref, listeners, process, database, _ = prepare(emulator)
    settled(ecs)
    hooks = [dict(targetType='PAUSE', lifecycleStages=['PRE_PRODUCTION_TRAFFIC_SHIFT']) for _ in range(2)]
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(lifecycleHooks=hooks,
        canaryConfiguration=dict(canaryPercent=.1, canaryBakeTimeInMinutes=1)))
    doc = paused(ecs)
    proceed(ecs, doc)
    time.sleep(.3)
    assert weights(elb, listeners[0]['ListenerArn'])[ref['groups'][1]] == 0
    remaining = paused(ecs)
    assert sum(h['status'] == 'AWAITING_ACTION' for h in remaining['lifecycleHookDetails']) == 1
    proceed(ecs, remaining)
    until(lambda: weights(elb, listeners[0]['ListenerArn'])[ref['groups'][1]] == 1)
    # The first 0.1% shift has a nonzero source weight; it is not the final shift.
    assert weights(elb, listeners[0]['ListenerArn'])[ref['groups'][0]] == 999
    process.kill(); process.wait(timeout=15); emulator()
    time.sleep(.5)
    assert weights(elb, listeners[0]['ListenerArn'])[ref['groups'][0]] == 999
    execute(database, "UPDATE ecs_services SET internal=json_set(internal,'$.traffic.stageAt',unixepoch()-61)")
    doc = paused(ecs)
    assert not {h['hookId'] for h in doc['lifecycleHookDetails']} & {h['hookId'] for h in remaining['lifecycleHookDetails']}
    proceed(ecs, doc); proceed(ecs, paused(ecs)); settled(ecs)


@pytest.mark.parametrize('change', [
    dict(strategy=17), dict(canaryConfiguration=dict(canaryPercent=.01)), dict(canaryConfiguration=dict(canaryPercent=100.1)),
    dict(canaryConfiguration=dict(canaryBakeTimeInMinutes=-1)), dict(linearConfiguration=dict(stepPercent=10)),
    dict(deploymentCircuitBreaker=dict(enable=True, rollback=True)),
    dict(lifecycleHooks=[dict(targetType='PAUSE', lifecycleStages=['PRODUCTION_TRAFFIC_SHIFT'])]),
    dict(lifecycleHooks=[dict(targetType='PAUSE', lifecycleStages=['PRE_SCALE_UP'], timeoutConfiguration=dict(timeoutInMinutes=0))]),
    dict(lifecycleHooks=[dict(targetType='AWS_LAMBDA', hookTargetArn='arn:aws:lambda:us-east-1:000000000000:function:hook', lifecycleStages=['PRE_SCALE_UP'])]),
])
def test_invalid_deployment_updates_are_atomic(emulator, change):
    ecs, _, _, _, _, _, _ = prepare(emulator)
    before = settled(ecs)
    unchecked = boto3.client('ecs', endpoint_url=ecs.meta.endpoint_url, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test', config=Config(parameter_validation=False, retries={'max_attempts':0}))
    with pytest.raises(ClientError):
        unchecked.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=change)
    after = describe(ecs)
    assert after['deploymentConfiguration'] == before['deploymentConfiguration']
    assert after['deployments'] == before['deployments']


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires native ECS')
def test_native_canary_keeps_source_tasks_serving_and_rolls_back(emulator):
    import requests
    from test_ecs_native import qmp
    arguments = ['--ecs-native', '--qemu', os.environ['AWS_MOCK_QEMU'], '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'],
                 '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE']]
    ecs, elb, ref, listeners, process, database, _ = prepare(emulator, runtime=arguments)
    session = requests.Session(); session.trust_env = False
    try:
        settled(ecs)
        for group in ref['groups']:
            elb.modify_target_group(TargetGroupArn=group, HealthCheckProtocol='HTTP', HealthCheckPath='/',
                HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=4, HealthyThresholdCount=2, UnhealthyThresholdCount=2)
            elb.modify_target_group_attributes(TargetGroupArn=group, Attributes=[dict(Key='deregistration_delay.timeout_seconds', Value='1')])
        def revision(label):
            return web_revision(ecs, label=label, image='docker.io/library/python:3.11-alpine')
        ecs.update_service(cluster='app', service='web', desiredCount=1)
        settled(ecs, timeout=900)
        original_tasks = ecs.list_tasks(cluster='app', serviceName='web')['taskArns']
        assert len(original_tasks) == 1
        lb = elb.describe_load_balancers()['LoadBalancers'][0]
        host = json.loads(records(database, 'SELECT document FROM elbv2_resources WHERE arn=?', [lb['LoadBalancerArn']])[0][0])['DNSName']
        def url(index):
            private = json.loads(records(database, 'SELECT internal FROM elbv2_resources WHERE arn=?', [listeners[index]['ListenerArn']])[0][0])
            return f'http://{host}:{private["nativePort"]}/'
        def read(index=0):
            response = session.get(url(index), timeout=10); response.raise_for_status()
            return response.json()['label']
        assert read() == 'original'
        candidate = revision('candidate')
        ecs.update_service(cluster='app', service='web', taskDefinition=candidate['taskDefinitionArn'],
            deploymentConfiguration=dict(canaryConfiguration=dict(canaryPercent=50, canaryBakeTimeInMinutes=0),
                lifecycleHooks=[dict(targetType='PAUSE', lifecycleStages=['PRE_PRODUCTION_TRAFFIC_SHIFT'])]))
        first = paused(ecs, timeout=120)
        assert describe(ecs)['runningCount'] == 2
        assert read() == 'original' and read(1) == 'candidate'
        proceed(ecs, first)
        second = paused(ecs, timeout=120)
        assert second['lifecycleHookDetails'][0]['hookId'] != first['lifecycleHookDetails'][0]['hookId']
        # Fresh TCP connections observe both candidates while all original tasks stay alive.
        labels = set()
        for _ in range(30):
            response = session.get(url(0), headers={'Connection':'close'}, timeout=10)
            response.raise_for_status(); labels.add(response.json()['label'])
        assert labels == {'original', 'candidate'}
        assert set(original_tasks) <= set(ecs.list_tasks(cluster='app', serviceName='web')['taskArns'])
        proceed(ecs, second, 'ROLLBACK')
        settled(ecs, timeout=120)
        assert ecs.list_tasks(cluster='app', serviceName='web')['taskArns'] == original_tasks
        assert {read() for _ in range(10)} == {'original'}
        ecs.delete_service(cluster='app', service='web', force=True); settled(ecs, inactive=True)
    finally:
        session.close()
        process.terminate(); process.wait(timeout=30)
        try: qmp(database.with_suffix(database.suffix+'.ecs'), 'quit')
        except (OSError, ValueError): pass


@pytest.mark.parametrize('crash', [False, True])
def test_independent_traffic_receipt_replay_and_rollback(services, emulator, tmp_path, crash):
    from test_autoscaling_discovered_tracking import cw_delay
    from types import SimpleNamespace
    ecs, elb, ref, listeners, process, database, _ = prepare(emulator, independent=services)
    settled(ecs)
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(
        lifecycleHooks=[dict(targetType='PAUSE', lifecycleStages=['PRE_PRODUCTION_TRAFFIC_SHIFT'])]))
    first = paused(ecs)
    with cw_delay(SimpleNamespace(root=tmp_path), services, 'ApplyEcsDeploymentTraffic',
                  service='elasticloadbalancing', lose=not crash, first_only=True) as (entered, resume, calls):
        proceed(ecs, first)
        assert entered.wait(15)
        assert weights(elb, listeners[0]['ListenerArn'])[ref['groups'][1]] == 50
        pending = json.loads(records(database, "SELECT json_extract(internal,'$.trafficPending') FROM ecs_services")[0][0])
        assert pending == calls[0]
        if crash:
            process.kill(); process.wait(timeout=15)
        resume.set()
    if crash: services('ecs', '--docker', '/nonexistent/unused-docker')
    second = paused(ecs)
    assert second['lifecycleHookDetails'][0]['hookId'] != first['lifecycleHookDetails'][0]['hookId']
    ecs.stop_service_deployment(serviceDeploymentArn=second['serviceDeploymentArn'], stopType='ROLLBACK')
    settled(ecs)
    assert weights(elb, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [1, 0]))
    restored = deployment(ecs)['targetServiceRevision']
    assert restored['requestedProductionTrafficWeight'] == 100
    assert restored['requestedTestTrafficWeight'] == 100
    assert not records(database, "SELECT name FROM sqlite_master WHERE name='elbv2_resources'")


@pytest.mark.parametrize('rollback', [False, True])
def test_canary_alarm_restoration_and_manual_recovery(emulator, rollback):
    from test_ecs_deployment_alarms import alarm
    ecs, elb, ref, listeners, _, _, _ = prepare(emulator)
    settled(ecs)
    cw = client(ecs.meta.endpoint_url, 'cloudwatch'); alarm(cw)
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(
        alarms=dict(alarmNames=['release'], enable=True, rollback=rollback),
        lifecycleHooks=[dict(targetType='PAUSE', lifecycleStages=['POST_PRODUCTION_TRAFFIC_SHIFT'])]))
    doc = paused(ecs)
    cw.set_alarm_state(AlarmName='release', StateValue='ALARM', StateReason='Candidate error')
    if not rollback:
        until(lambda: describe(ecs)['deployments'][0]['rolloutState'] == 'FAILED')
        assert weights(elb, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [0, 1]))
        ecs.stop_service_deployment(serviceDeploymentArn=doc['serviceDeploymentArn'], stopType='ROLLBACK')
    until(lambda: weights(elb, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [1, 0])))
    settled(ecs)
    result = ecs.describe_service_deployments(serviceDeploymentArns=[doc['serviceDeploymentArn']])['serviceDeployments'][0]
    assert result['status'] == 'ROLLBACK_SUCCESSFUL'



def test_pause_timeout_continue_and_route_ownership(emulator):
    ecs, elb, ref, listeners, _, database, created = prepare(emulator, lifecycleHooks=[dict(targetType='PAUSE',
        lifecycleStages=['PRE_SCALE_UP'], timeoutConfiguration=dict(timeoutInMinutes=1, action='CONTINUE'))])
    doc = paused(ecs)
    import requests
    invalid = requests.post(ecs.meta.endpoint_url, json=dict(serviceDeploymentArn=doc['serviceDeploymentArn'],
        hookId=doc['lifecycleHookDetails'][0]['hookId'], action=17), headers={
            'x-amz-target':'AmazonEC2ContainerServiceV20141113.ContinueServiceDeployment'}, timeout=10)
    assert invalid.status_code == 400
    assert paused(ecs)['lifecycleHookDetails'] == doc['lifecycleHookDetails']
    with pytest.raises(ClientError, match='ResourceInUse'):
        ecs.create_service(cluster='app', serviceName='other', taskDefinition='app', desiredCount=0, launchType='FARGATE',
            networkConfiguration=created['networkConfiguration'], loadBalancers=ref['bindings'],
            deploymentConfiguration=dict(strategy='CANARY', bakeTimeInMinutes=0))
    assert ecs.list_services(cluster='app')['serviceArns'] == [created['serviceArn']]
    execute(database, "UPDATE ecs_services SET internal=json_set(internal,'$.traffic.hooks[0].expiresAt',0)")
    settled(ecs)
    with pytest.raises(ClientError): proceed(ecs, doc)



def test_failed_initial_deployment_can_retry_and_change_traffic_strategy(emulator):
    ecs, elb, ref, listeners, _, _, _ = prepare(emulator, lifecycleHooks=[dict(targetType='PAUSE', lifecycleStages=['PRE_SCALE_UP'])])
    first = paused(ecs); proceed(ecs, first, 'ROLLBACK')
    until(lambda: deployment(ecs)['status'] == 'ROLLBACK_FAILED')
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(lifecycleHooks=[]))
    settled(ecs)
    assert weights(elb, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [1, 0]))
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(strategy='LINEAR',
        linearConfiguration=dict(stepPercent=50, stepBakeTimeInMinutes=0)))
    settled(ecs)
    assert weights(elb, listeners[0]['ListenerArn']) == dict(zip(ref['groups'], [0, 1]))
    assert 'canaryConfiguration' not in describe(ecs)['deploymentConfiguration']


def test_hook_event_delivery_is_atomic_and_recovers_after_restart(emulator):
    from test_sns import queue, messages
    ecs, _, _, _, process, database, _ = prepare(emulator)
    settled(ecs)
    events, sqs = client(ecs.meta.endpoint_url, 'events'), client(ecs.meta.endpoint_url, 'sqs')
    url, arn = queue(sqs, 'hook-events')
    events.put_rule(Name='hooks', EventPattern=json.dumps({'source':['aws.ecs'], 'detail-type':['ECS Hook State Change']}))
    events.put_targets(Rule='hooks', Targets=[dict(Id='queue', Arn=arn)])
    execute(database, "CREATE TRIGGER fail_hook_ack BEFORE DELETE ON ecs_deployment_events BEGIN SELECT RAISE(FAIL,'hook receipt failed'); END")
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(
        lifecycleHooks=[dict(targetType='PAUSE', lifecycleStages=['PRE_SCALE_UP', 'POST_PRODUCTION_TRAFFIC_SHIFT'])]))
    first = paused(ecs)
    pending = json.loads(records(database, 'SELECT document FROM ecs_deployment_events')[0][0])
    assert pending['detail']['hookId'] == first['lifecycleHookDetails'][0]['hookId']
    assert not messages(sqs, url, wait=1)
    process.kill(); process.wait(timeout=15); emulator()
    execute(database, 'DROP TRIGGER fail_hook_ack')
    received = messages(sqs, url, wait=5)
    assert len(received) == 1 and json.loads(received[0]['Body']) == pending
    proceed(ecs, first)
    second = paused(ecs)
    received = [json.loads(m['Body']) for m in messages(sqs, url, count=2, wait=5)]
    assert {v['detail']['eventName'] for v in received} == {'HOOK_SUCCEEDED', 'HOOK_AWAITING_ACTION'}
    assert all(v['detail']['serviceDeploymentArn'] == first['serviceDeploymentArn'] for v in received)
    proceed(ecs, second, 'ROLLBACK'); settled(ecs)
    failed = [json.loads(m['Body']) for m in messages(sqs, url, wait=5)]
    assert len(failed) == 1 and failed[0]['detail']['eventName'] == 'HOOK_FAILED'
    assert not records(database, 'SELECT id FROM ecs_deployment_events')


def test_independent_hook_events_survive_eventbridge_outage_and_ecs_restart(services, emulator):
    from test_sns import queue, messages
    event_process, event_endpoint, _ = services('events')
    _, sqs_endpoint, _ = services('sqs')
    ecs, _, _, _, process, database, _ = prepare(emulator, independent=services)
    settled(ecs)
    events, sqs = client(event_endpoint, 'events'), client(sqs_endpoint, 'sqs')
    url, arn = queue(sqs, 'hook-events')
    events.put_rule(Name='hooks', EventPattern=json.dumps({'source':['aws.ecs'], 'detail-type':['ECS Hook State Change']}))
    events.put_targets(Rule='hooks', Targets=[dict(Id='queue', Arn=arn)])
    event_process.kill(); event_process.wait(timeout=15)
    ecs.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=dict(
        lifecycleHooks=[dict(targetType='PAUSE', lifecycleStages=['PRE_PRODUCTION_TRAFFIC_SHIFT'])]))
    first = paused(ecs)
    pending = json.loads(records(database, 'SELECT document FROM ecs_deployment_events')[0][0])
    process.kill(); process.wait(timeout=15); services('ecs', '--docker', '/nonexistent/unused-docker')
    services('events')
    received = messages(sqs, url, wait=10)
    assert len(received) == 1 and json.loads(received[0]['Body']) == pending
    assert paused(ecs)['lifecycleHookDetails'] == first['lifecycleHookDetails']
    proceed(ecs, first)
    second = paused(ecs); proceed(ecs, second, 'ROLLBACK'); settled(ecs)
    received = [json.loads(m['Body']) for m in messages(sqs, url, count=3, wait=10)]
    assert {v['detail']['eventName'] for v in received} == {'HOOK_SUCCEEDED', 'HOOK_AWAITING_ACTION', 'HOOK_FAILED'}
    assert not records(database, 'SELECT id FROM ecs_deployment_events')
    assert not records(database, "SELECT name FROM sqlite_master WHERE name='eventbridge_rules'")

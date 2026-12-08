"""CloudWatch alarm failure, corrective releases, and persistent deployment bake time."""
import os
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_ecs import client, definition
from test_ecs_services import service, describe, settled
from test_sns import client as aws


def alarm(api, name='release', state='OK'):
    api.put_metric_alarm(AlarmName=name, Namespace='LocalDeployments', MetricName='Failures',
        Statistic='Sum', Period=60, EvaluationPeriods=1, Threshold=1,
        ComparisonOperator='GreaterThanThreshold', TreatMissingData='ignore')
    api.set_alarm_state(AlarmName=name, StateValue=state, StateReason='Local deployment scenario')


def settings(rollback=True, bake=1):
    return dict(alarms=dict(alarmNames=['release'], enable=True, rollback=rollback), bakeTimeInMinutes=bake)


def baking(api):
    return until(lambda: describe(api)['deployments'][0]['rolloutStateReason'] == 'Waiting for deployment alarm bake time')


@pytest.fixture(params=['combined', 'separate'])
def monitored(request, emulator, services):
    if request.param == 'combined':
        process, endpoint, state = emulator()
        restart = lambda: emulator()
        cloudwatch = aws(endpoint, 'cloudwatch')
    else:
        _, cw_endpoint, _ = services('cloudwatch')
        cloudwatch = aws(cw_endpoint, 'cloudwatch')
        process, endpoint, state = services('ecs')
        restart = lambda: services('ecs')
    api = client(endpoint); api.create_cluster(clusterName='app'); definition(api)
    return api, cloudwatch, process, restart


@pytest.mark.parametrize('rollback', [False, True])
def test_alarm_failure_retains_history_and_restores_previous_revision(monitored, rollback):
    api, cw, process, restart = monitored
    good = service(api); settled(api)
    alarm(cw)
    bad = definition(api)
    api.update_service(cluster='app', service='web', taskDefinition=bad['taskDefinitionArn'], deploymentConfiguration=settings(rollback))
    baking(api)
    # Monitoring and bake progress must survive owner restart.
    process.terminate(); assert process.wait(timeout=30) == 0
    restart()
    baking(api)
    cw.set_alarm_state(AlarmName='release', StateValue='ALARM', StateReason='Observed deployment error')
    if rollback:
        until(lambda: describe(api)['taskDefinition'] == good['taskDefinition'])
        recovered = settled(api, timeout=15)
        assert recovered['desiredCount'] == 0
    else:
        until(lambda: describe(api)['deployments'][0]['rolloutState'] == 'FAILED')
        assert describe(api)['taskDefinition'] == bad['taskDefinitionArn']
    history = api.list_service_deployments(cluster='app', service='web')['serviceDeployments']
    details = api.describe_service_deployments(serviceDeploymentArns=[item['serviceDeploymentArn'] for item in history])['serviceDeployments']
    assert any(item['status'] == 'STOPPED' and 'CloudWatch alarm' in item.get('statusReason', '') for item in details)
    # A new revision can recover while the same alarm is still firing.
    fixed = definition(api)
    api.update_service(cluster='app', service='web', taskDefinition=fixed['taskDefinitionArn'])
    assert settled(api, timeout=15)['taskDefinition'] == fixed['taskDefinitionArn']
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


def test_initial_alarm_and_disabled_monitoring_do_not_block_release(monitored):
    api, cw, _, _ = monitored
    alarm(cw, state='ALARM')
    service(api, deploymentConfiguration=settings())
    settled(api, timeout=15)
    config = settings(); config['alarms'].update(enable=False, alarmNames=[])
    api.update_service(cluster='app', service='web', forceNewDeployment=True, deploymentConfiguration=config)
    settled(api, timeout=15)
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


def test_composite_alarm_without_a_completed_revision_stops(monitored):
    api, cw, _, _ = monitored
    alarm(cw, name='underlying')
    cw.put_composite_alarm(AlarmName='release', AlarmRule='ALARM("underlying")')
    until(lambda: cw.describe_alarms(AlarmNames=['release'], AlarmTypes=['CompositeAlarm'])['CompositeAlarms'][0]['StateValue'] == 'OK')
    service(api, deploymentConfiguration=settings())
    baking(api)
    cw.set_alarm_state(AlarmName='underlying', StateValue='ALARM', StateReason='Application failure')
    until(lambda: describe(api)['deployments'][0]['rolloutState'] == 'FAILED')
    assert len(describe(api)['deployments']) == 1
    assert not any('Rolling back' in event['message'] for event in describe(api)['events'])
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


def test_independent_cloudwatch_outage_does_not_lose_monitoring(services):
    owner, url, _ = services('cloudwatch'); cw = aws(url, 'cloudwatch'); alarm(cw)
    _, url, _ = services('ecs'); api = client(url)
    api.create_cluster(clusterName='app'); definition(api)
    service(api, deploymentConfiguration=settings(rollback=False)); baking(api)
    owner.terminate(); assert owner.wait(timeout=30) == 0
    time.sleep(1.2)
    assert describe(api)['deployments'][0]['rolloutState'] == 'IN_PROGRESS'
    _, url, _ = services('cloudwatch'); cw = aws(url, 'cloudwatch')
    cw.set_alarm_state(AlarmName='release', StateValue='ALARM', StateReason='Failure during observer outage')
    until(lambda: describe(api)['deployments'][0]['rolloutState'] == 'FAILED')
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


def test_bake_time_survives_restart_and_completed_revision_stays_complete(emulator):
    process, endpoint, _ = emulator()
    api, cw = client(endpoint), aws(endpoint, 'cloudwatch')
    api.create_cluster(clusterName='app'); definition(api); alarm(cw)
    # An alarm in another account must not fail or disable this deployment.
    other = aws(endpoint, 'cloudwatch', account='111111111111'); alarm(other, state='ALARM')
    service(api, deploymentConfiguration=settings())
    baking(api); started = time.monotonic()
    time.sleep(2)
    process.terminate(); assert process.wait(timeout=30) == 0
    emulator()
    baking(api)
    settled(api, timeout=65)
    assert 55 < time.monotonic() - started < 66
    cw.set_alarm_state(AlarmName='release', StateValue='ALARM', StateReason='After deployment completion')
    time.sleep(2)
    assert describe(api)['deployments'][0]['rolloutState'] == 'COMPLETED'
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


@pytest.mark.parametrize('change', [
    {'alarms': {'enable': True, 'rollback': True, 'alarmNames': []}},
    {'alarms': {'enable': True, 'rollback': True, 'alarmNames': ['same', 'same']}},
    {'alarms': {'enable': True, 'rollback': True, 'alarmNames': ['x'] * 11}},
    {'bakeTimeInMinutes': -1}, {'bakeTimeInMinutes': 1441},
])
def test_invalid_alarm_configuration_does_not_mutate_service(emulator, change):
    _, endpoint, _ = emulator(); api = client(endpoint)
    api.create_cluster(clusterName='app'); definition(api)
    service(api); before = settled(api)
    with pytest.raises(ClientError):
        api.update_service(cluster='app', service='web', deploymentConfiguration=change)
    assert describe(api) == before
    api.delete_service(cluster='app', service='web'); settled(api, inactive=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS_NATIVE') != '1', reason='Requires native ECS')
def test_native_healthy_revision_rolls_back_when_its_alarm_fires(emulator):
    from test_ecs_native import qmp
    process, endpoint, state = emulator('--ecs-native', '--qemu', os.environ['AWS_MOCK_QEMU'],
        '--qemu-img', os.environ['AWS_MOCK_QEMU_IMG'], '--ecs-image', os.environ['AWS_MOCK_ECS_IMAGE'])
    api, cw = client(endpoint), aws(endpoint, 'cloudwatch')
    api.create_cluster(clusterName='app'); alarm(cw)
    def revision(version):
        return definition(api, containerDefinitions=[dict(name='web', image='docker.io/library/alpine:3.21',
            entryPoint=['sh', '-c'], command=['exec sleep 600'], memory=64, stopTimeout=1,
            environment=[dict(name='VERSION', value=version)],
            healthCheck=dict(command=['CMD', 'true'], interval=5, timeout=2, retries=2))])
    try:
        good = revision('original')
        service(api, desiredCount=1, deploymentConfiguration=settings(bake=0))
        settled(api, timeout=900)
        candidate = revision('candidate')
        api.update_service(cluster='app', service='web', taskDefinition=candidate['taskDefinitionArn'], deploymentConfiguration=settings())
        until(lambda: describe(api)['deployments'][0]['rolloutStateReason'] == 'Waiting for deployment alarm bake time', timeout=120)
        assert describe(api)['runningCount'] == 1
        cw.set_alarm_state(AlarmName='release', StateValue='ALARM', StateReason='Candidate application error')
        until(lambda: describe(api)['taskDefinition'] == good['taskDefinitionArn'], timeout=20)
        recovered = settled(api, timeout=120)
        assert recovered['runningCount'] == recovered['desiredCount'] == 1
        arns = api.list_tasks(cluster='app', serviceName='web')['taskArns']
        tasks = api.describe_tasks(cluster='app', tasks=arns)['tasks']
        assert len(tasks) == 1 and tasks[0]['taskDefinitionArn'] == good['taskDefinitionArn']
        assert tasks[0]['healthStatus'] == 'HEALTHY'
        api.delete_service(cluster='app', service='web', force=True); settled(api, inactive=True)
    finally:
        process.terminate(); process.wait(timeout=30)
        try: qmp(state.with_suffix(state.suffix + '.ecs'), 'quit')
        except (OSError, ValueError): pass

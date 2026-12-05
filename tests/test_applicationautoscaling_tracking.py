import copy
import datetime as dt
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_applicationautoscaling import SCOPE, start, count
from test_applicationautoscaling_policy import policies, activities, repeat
from test_applicationautoscaling_schedule import wait
from test_cloudwatch_alarms import request
from test_iam_service_linked import client, error


def tracking(api, name='track', **kwargs):
    config = {'TargetValue': 50, 'PredefinedMetricSpecification': {'PredefinedMetricType': 'ECSServiceAverageCPUUtilization'}}
    if 'CustomizedMetricSpecification' in kwargs: config.pop('PredefinedMetricSpecification')
    config.update(kwargs)
    return api.put_scaling_policy(**SCOPE, PolicyName=name, PolicyType='TargetTrackingScaling', TargetTrackingScalingPolicyConfiguration=config)


def alarms(cw):
    return cw.describe_alarms(AlarmNamePrefix='TargetTracking-')['MetricAlarms']


def pair(cw, policy):
    return {('high' if a['ComparisonOperator'] == 'GreaterThanThreshold' else 'low'): a
        for a in alarms(cw) if policy in a['AlarmActions']}


def custom(name='Requests'):
    return {'Namespace': 'TrackingTests', 'MetricName': name, 'Statistic': 'Average',
        'Dimensions': [{'Name': 'Service', 'Value': 'web'}]}


def points(cw, value, name='Requests', periods=15):
    minute = int(time.time() // 60) * 60
    cw.put_metric_data(Namespace='TrackingTests', MetricData=[{'MetricName': name, 'Dimensions': custom(name)['Dimensions'],
        'Value': value, 'Timestamp': dt.datetime.fromtimestamp(minute - 60 * n, dt.timezone.utc)} for n in range(1, periods + 1)])


def test_managed_alarm_defaults_updates_restart_deletion_and_user_alarm_ownership(emulator):
    process, endpoint, database, ecs, api = start(emulator)
    cw = client(endpoint, 'cloudwatch')
    api.register_scalable_target(**SCOPE, MinCapacity=0, MaxCapacity=5)
    result = tracking(api); arn = result['PolicyARN']
    original = policies(api)[0]
    config = original['TargetTrackingScalingPolicyConfiguration']
    assert config['ScaleInCooldown'] == config['ScaleOutCooldown'] == 300
    assert config['DisableScaleIn'] is False and len(result['Alarms']) == 2
    managed = pair(cw, arn)
    assert managed['high']['EvaluationPeriods'] == 3 and managed['high']['Threshold'] == 50
    assert managed['low']['EvaluationPeriods'] == 15 and managed['low']['Threshold'] == 45
    assert all(a['Period'] == 60 and a['MetricName'] == 'CPUUtilization' and a['Namespace'] == 'AWS/ECS' for a in managed.values())
    assert {a['AlarmArn'] for a in managed.values()} == {a['AlarmARN'] for a in result['Alarms']}
    tracking(api, TargetValue=60, ScaleOutCooldown=10, DisableScaleIn=True)
    assert len(alarms(cw)) == 1 and alarms(cw)[0]['AlarmName'] == managed['high']['AlarmName']
    tracking(api, TargetValue=60, DisableScaleIn=False)
    assert pair(cw, arn)['low']['Threshold'] == 54
    assert policies(api)[0]['CreationTime'] == original['CreationTime']
    # No-configuration updates retain all tracking configuration and identity.
    assert api.put_scaling_policy(**SCOPE, PolicyName='track')['PolicyARN'] == arn
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    assert pair(cw, arn)['high']['Threshold'] == 60
    # Explicitly deleting an owned alarm releases the name; a replacement is user-owned.
    name = managed['low']['AlarmName']
    cw.delete_alarms(AlarmNames=[name]); cw.put_metric_alarm(**dict(request(), AlarmName=name))
    cw.put_metric_alarm(**dict(request(AlarmActions=[arn]), AlarmName='user'))
    api.delete_scaling_policy(**SCOPE, PolicyName='track')
    remaining = cw.describe_alarms()['MetricAlarms']
    assert {a['AlarmName'] for a in remaining} == {name, 'user'}
    assert all(a['AlarmActions'] == [] for a in remaining)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM application_scaling_alarms').fetchone()[0] == 0


def test_custom_metrics_duplicate_validation_and_transactional_alarm_creation(emulator):
    _, endpoint, database, ecs, api = start(emulator)
    cw = client(endpoint, 'cloudwatch')
    api.register_scalable_target(**SCOPE, MinCapacity=0, MaxCapacity=5)
    metric = custom(); metric['Dimensions'] += [{'Name': 'Environment', 'Value': 'local'}]
    tracking(api, CustomizedMetricSpecification=metric)
    original = policies(api); before = alarms(cw)
    duplicate = copy.deepcopy(metric); duplicate['Dimensions'].reverse()
    error('ValidationException', lambda: tracking(api, 'duplicate', CustomizedMetricSpecification=duplicate))
    for config in [
        {'TargetValue': 0}, {'TargetValue': -1}, {'TargetValue': 2.0**361}, {'ScaleInCooldown': -1},
        {'CustomizedMetricSpecification': dict(custom(), Dimensions=[{'Name': 'x', 'Value': 'a'}, {'Name': 'x', 'Value': 'b'}])},
        {'CustomizedMetricSpecification': dict(custom(), Statistic='Wrong')},
        {'PredefinedMetricSpecification': {'PredefinedMetricType': 'ECSServiceAverageCPUUtilization', 'ResourceLabel': 'invalid'}},
    ]:
        with pytest.raises(ClientError): tracking(api, 'invalid', **config)
        assert policies(api) == original and alarms(cw) == before
    for config in [
        {'PredefinedMetricSpecification': {'PredefinedMetricType': 'ECSServiceAverageCPUUtilizationHighResolution'}},
    ]:
        error('NotImplemented', lambda: tracking(api, 'unsupported', **config))
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_low_alarm BEFORE INSERT ON cloudwatch_alarms
            WHEN NEW.name LIKE '%-AlarmLow-%'
            BEGIN SELECT RAISE(FAIL,'injected tracking alarm failure'); END""")
    error('InternalError', lambda: tracking(api, 'atomic', CustomizedMetricSpecification=custom('Other')))
    assert policies(api) == original and alarms(cw) == before
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_low_alarm')
    for other in [client(endpoint, 'application-autoscaling', account='111111111111'), client(endpoint, 'application-autoscaling', region='eu-west-1')]:
        assert policies(other) == []
        error('ObjectNotFoundException', other.delete_scaling_policy, **SCOPE, PolicyName='track')
    api.deregister_scalable_target(**SCOPE)
    assert alarms(cw) == [] and policies(api) == []


def test_missing_data_and_real_metrics_bootstrap_once_with_cooldown_and_crash_recovery(emulator):
    process, endpoint, database, ecs, api = start(emulator)
    cw = client(endpoint, 'cloudwatch')
    api.register_scalable_target(**SCOPE, MinCapacity=0, MaxCapacity=5)
    arn = tracking(api, CustomizedMetricSpecification=custom())['PolicyARN']
    wait(lambda: all(a['StateValue'] == 'INSUFFICIENT_DATA' for a in alarms(cw)))
    assert count(ecs) == 0 and activities(api) == []
    points(cw, 75, periods=3)
    wait(lambda: count(ecs) == 1)
    # Failed native task starts must not cause repeated increases from zero running tasks.
    repeat(database); wait(lambda: len(activities(api, IncludeNotScaledActivities=True)) >= 2)
    assert count(ecs) == 1 and len(activities(api)) == 1
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    assert pair(cw, arn)['high']['StateValue'] == 'ALARM'
    repeat(database); wait(lambda: len(activities(api, IncludeNotScaledActivities=True)) >= 3)
    assert count(ecs) == 1 and len(activities(api)) == 1


def test_policy_deletion_without_cloudwatch_removes_only_owned_alarms(emulator):
    binary = os.environ.get('AWS_MOCK_APPLICATION_SCALING_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_APPLICATION_SCALING_ONLY_BINARY to test CloudWatch removal')
    process, endpoint, database, ecs, api = start(emulator)
    cw = client(endpoint, 'cloudwatch')
    api.register_scalable_target(**SCOPE, MinCapacity=0, MaxCapacity=5)
    arn = tracking(api)['PolicyARN']
    cw.put_metric_alarm(**request(AlarmActions=[arn]))
    process.terminate(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
    error('NotImplemented', lambda: tracking(api, 'unavailable', CustomizedMetricSpecification=custom()))
    api.delete_scaling_policy(**SCOPE, PolicyName='track')
    process.terminate(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    remaining = cw.describe_alarms()['MetricAlarms']
    assert len(remaining) == 1 and remaining[0]['AlarmName'] == 'requests' and remaining[0]['AlarmActions'] == []


def test_metric_math_uses_cloudwatch_measurements_and_survives_restart(emulator):
    process, endpoint, database, ecs, api = start(emulator)
    cw = client(endpoint, 'cloudwatch')
    api.register_scalable_target(**SCOPE, MinCapacity=0, MaxCapacity=5)
    queries = [
        {'Id': 'demand', 'Expression': '(load + pending) / running', 'ReturnData': True},
        *[{'Id': id, 'ReturnData': False, 'MetricStat': {'Metric': {
            'Namespace': 'TrackingTests', 'MetricName': name, 'Dimensions': custom(name)['Dimensions']},
            'Stat': 'Average'}} for id, name in [('load', 'Requests'), ('pending', 'Pending'), ('running', 'Running')]],
    ]
    arn = tracking(api, TargetValue=40, CustomizedMetricSpecification={'Metrics': queries})['PolicyARN']
    managed = pair(cw, arn)
    assert 'Period' not in managed['high']
    assert managed['high']['Metrics'][0]['Expression'] == '(load + pending) / running'
    assert all(q['MetricStat']['Period'] == 60 for q in managed['high']['Metrics'][1:])
    for query in [
        [{'Id': 'bad', 'Expression': 'missing + 1', 'ReturnData': True}],
        [{'Id': 'scalar', 'Expression': '1', 'ReturnData': True}],
        queries + [queries[0]],
    ]:
        with pytest.raises(ClientError):
            tracking(api, 'invalid', CustomizedMetricSpecification={'Metrics': query})
    assert len(policies(api)) == 1
    points(cw, 75, periods=3)
    points(cw, 25, name='Pending', periods=3)
    points(cw, 2, name='Running', periods=3)
    wait(lambda: count(ecs) == 1)
    assert pair(cw, arn)['high']['StateValue'] == 'ALARM'
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    assert policies(api)[0]['TargetTrackingScalingPolicyConfiguration']['CustomizedMetricSpecification'] == {'Metrics': queries}
    assert tracking(api, TargetValue=40, CustomizedMetricSpecification={'Metrics': queries})['PolicyARN'] == arn
    api.delete_scaling_policy(**SCOPE, PolicyName='track')
    assert alarms(cw) == []

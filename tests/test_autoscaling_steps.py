import json
import os
import sqlite3

import pytest

from test_autoscaling_policies import policies, history, policy
from test_autoscaling_schedules import setup, group, cleanup
from test_autoscaling import client, wait_for
from test_instances import ec2_client
from test_launch_templates import error
from test_cloudwatch_metrics import client as cloudwatch
from test_cloudwatch_alarms import request, datapoint, state
from test_applicationautoscaling_policy import repeat


def step_policy(api, name='step', **changes):
    args = dict(AutoScalingGroupName='first', PolicyName=name, PolicyType='StepScaling',
                AdjustmentType='ChangeInCapacity', StepAdjustments=[
                    {'MetricIntervalLowerBound': 0, 'MetricIntervalUpperBound': 10, 'ScalingAdjustment': 1},
                    {'MetricIntervalLowerBound': 10, 'ScalingAdjustment': 2}])
    args.update(changes)
    return api.put_scaling_policy(**args)['PolicyARN']


def execute(api, arn, value, threshold=50):
    api.execute_policy(PolicyName=arn, MetricValue=value, BreachThreshold=threshold, HonorCooldown=True)


def test_step_configuration_replacement_validation_scope_and_restart(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    arn = step_policy(api, EstimatedInstanceWarmup=30)
    original = policies(api, PolicyNames=[arn])[0]
    assert original['MetricAggregationType'] == 'Average'
    assert original['EstimatedInstanceWarmup'] == 30
    assert original['StepAdjustments'][0]['MetricIntervalLowerBound'] == 0
    assert len(policies(api, PolicyTypes=['StepScaling'])) == 1
    assert not policies(api, PolicyTypes=['SimpleScaling'])
    assert not policies(client(endpoint, key='111111111111'))
    assert not policies(client(endpoint, region='us-west-2'))
    error('ValidationError', client(endpoint, key='111111111111').execute_policy, PolicyName=arn, MetricValue=60, BreachThreshold=50)
    for changes in [
        {'StepAdjustments': []}, {'StepAdjustments': [{'ScalingAdjustment': 1}]},
        {'StepAdjustments': [{'MetricIntervalLowerBound': 0, 'MetricIntervalUpperBound': 0, 'ScalingAdjustment': 1}]},
        {'StepAdjustments': [{'MetricIntervalLowerBound': 0, 'MetricIntervalUpperBound': 10, 'ScalingAdjustment': 1}]},
        {'StepAdjustments': [{'MetricIntervalLowerBound': -10, 'MetricIntervalUpperBound': 0, 'ScalingAdjustment': -1}]},
        {'StepAdjustments': [{'MetricIntervalLowerBound': 0, 'MetricIntervalUpperBound': 10, 'ScalingAdjustment': 1}, {'MetricIntervalLowerBound': 9, 'ScalingAdjustment': 2}]},
        {'StepAdjustments': [{'MetricIntervalLowerBound': 0, 'MetricIntervalUpperBound': 10, 'ScalingAdjustment': 1}, {'MetricIntervalLowerBound': 11, 'ScalingAdjustment': 2}]},
        {'StepAdjustments': [{'MetricIntervalLowerBound': float('nan'), 'ScalingAdjustment': 1}]},
        {'StepAdjustments': [{'MetricIntervalLowerBound': 0, 'ScalingAdjustment': 1}] * 21},
        {'AdjustmentType': 'ExactCapacity', 'StepAdjustments': [{'MetricIntervalLowerBound': 0, 'ScalingAdjustment': -1}]},
        {'MetricAggregationType': 'Sum'}, {'EstimatedInstanceWarmup': -1}, {'MinAdjustmentMagnitude': 1},
    ]:
        error('ValidationError', lambda: step_policy(api, **changes))
        assert policies(api, PolicyNames=[arn])[0] == original
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_step BEFORE UPDATE ON autoscaling_policies BEGIN SELECT RAISE(ABORT,'injected step update'); END")
    error('InternalError', lambda: step_policy(api, MetricAggregationType='Maximum'))
    assert policies(api, PolicyNames=[arn])[0] == original
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_step')
    assert step_policy(api, MetricAggregationType='Minimum', Enabled=False, Cooldown=0) == arn
    updated = policies(api, PolicyNames=[arn])[0]
    assert 'EstimatedInstanceWarmup' not in updated and 'Cooldown' not in updated
    assert updated['MetricAggregationType'] == 'Minimum' and not updated['Enabled']
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    assert policies(api, PolicyNames=[arn])[0] == updated
    # Changing policy type replaces its configuration without replacing its identity.
    assert policy(api, name='step', Cooldown=0) == arn
    assert 'StepAdjustments' not in policies(api)[0] and 'MetricAggregationType' not in policies(api)[0]
    assert step_policy(api) == arn and 'ScalingAdjustment' not in policies(api)[0]
    cleanup(api, ec2, resources)


def test_manual_step_boundaries_requirements_and_pending_capacity(emulator):
    _, _, database, api, ec2, resources = setup(emulator)
    arn = step_policy(api, AdjustmentType='ExactCapacity', StepAdjustments=[
        {'MetricIntervalUpperBound': -10, 'ScalingAdjustment': 4},
        {'MetricIntervalLowerBound': -10, 'MetricIntervalUpperBound': 0, 'ScalingAdjustment': 3},
        {'MetricIntervalLowerBound': 0, 'MetricIntervalUpperBound': 10, 'ScalingAdjustment': 1},
        {'MetricIntervalLowerBound': 10, 'ScalingAdjustment': 2},
    ])
    for value, expected in [(39, 4), (40, 4), (40.1, 3), (49, 3), (50, 1), (59.9, 1), (60, 2), (61, 2)]:
        api.set_desired_capacity(AutoScalingGroupName='first', DesiredCapacity=0)
        execute(api, arn, value)
        assert group(api)['DesiredCapacity'] == expected
    for changes in [{}, {'MetricValue': 60}, {'BreachThreshold': 50}, {'MetricValue': float('inf'), 'BreachThreshold': 50}]:
        error('ValidationError', api.execute_policy, PolicyName=arn, **changes)
    api.set_desired_capacity(AutoScalingGroupName='first', DesiredCapacity=0)
    arn = step_policy(api, EstimatedInstanceWarmup=30)
    error('ValidationError', api.execute_policy, PolicyName=arn, MetricValue=49, BreachThreshold=50)
    execute(api, arn, 51)
    assert group(api)['DesiredCapacity'] == 1
    execute(api, arn, 59)
    assert group(api)['DesiredCapacity'] == 1 and history(api)[0]['StatusCode'] == 'Cancelled'
    assert step_policy(api, EstimatedInstanceWarmup=60) == arn
    execute(api, arn, 60)
    assert group(api)['DesiredCapacity'] == 2
    with sqlite3.connect(database) as db:
        private = json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='first'").fetchone()[0])
        assert private['stepLaunches'] == [{'from': 0, 'to': 1, 'warmup': 30}, {'from': 1, 'to': 2, 'warmup': 60}]
    api.update_auto_scaling_group(AutoScalingGroupName='first', DesiredCapacity=0)
    with sqlite3.connect(database) as db:
        assert 'stepLaunches' not in json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='first'").fetchone()[0])
    # The group's default warmup takes precedence over its cooldown.
    api.update_auto_scaling_group(AutoScalingGroupName='first', DefaultInstanceWarmup=7, DefaultCooldown=90)
    step_policy(api)
    execute(api, arn, 60)
    with sqlite3.connect(database) as db:
        assert json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='first'").fetchone()[0])['stepLaunches'][0]['warmup'] == 7
    cleanup(api, ec2, resources)


def test_step_alarm_aggregation_recovery_and_atomic_delivery(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    arn = step_policy(api)
    datapoint(cw, 15)
    cw.put_metric_alarm(**{**request(AlarmActions=[arn], TreatMissingData='ignore'), 'Threshold': 10})
    state(cw, 'ALARM')
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) == 2)
    assert group(api)['DesiredCapacity'] == 1
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) == 3)
    assert group(api)['DesiredCapacity'] == 1
    cw.delete_alarms(AlarmNames=['requests'])
    cw.put_metric_alarm(**{**request('snapshot', AlarmActions=[arn], TreatMissingData='ignore'), 'MetricName': 'Snapshot', 'Threshold': 10})
    # A queued action retains its evaluated metric snapshot through a failed acknowledgement.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_step_ack BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'injected step acknowledgement'); END")
    step_policy(api, MetricAggregationType='Maximum')
    cw.set_alarm_state(AlarmName='snapshot', StateValue='ALARM', StateReason='two points', StateReasonData=json.dumps({'recentDatapoints': [11, 20]}))
    wait_for(lambda: (database.parent / 'server.log').read_text(), lambda s: 'injected step acknowledgement' in s)
    assert group(api)['DesiredCapacity'] == 1 and len(history(api)) == 3
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_step_ack')
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 2)
    assert history(api)[0]['StatusCode'] == 'Successful'
    cw.delete_alarms(AlarmNames=['snapshot'])
    cleanup(api, ec2, resources)


@pytest.mark.parametrize('aggregation,points,comparison,expected', [
    ('Average', [10, 30], 'GreaterThanThreshold', 2),
    ('Minimum', [10, 30], 'GreaterThanThreshold', 1),
    ('Maximum', [10, 30], 'GreaterThanThreshold', 2),
    ('Average', [10], 'LessThanOrEqualToThreshold', 3),
    ('Average', [-1], 'LessThanThreshold', 4),
])
def test_alarm_step_aggregation_and_inclusive_boundaries(emulator, aggregation, points, comparison, expected):
    _, endpoint, _, api, ec2, resources = setup(emulator)
    arn = step_policy(api, AdjustmentType='ExactCapacity', MetricAggregationType=aggregation, StepAdjustments=[
        {'MetricIntervalUpperBound': -10, 'ScalingAdjustment': 4},
        {'MetricIntervalLowerBound': -10, 'MetricIntervalUpperBound': 0, 'ScalingAdjustment': 3},
        {'MetricIntervalLowerBound': 0, 'MetricIntervalUpperBound': 10, 'ScalingAdjustment': 1},
        {'MetricIntervalLowerBound': 10, 'ScalingAdjustment': 2},
    ])
    cw = cloudwatch(endpoint)
    cw.put_metric_alarm(**{**request(AlarmActions=[arn], TreatMissingData='ignore'), 'Threshold': 10, 'ComparisonOperator': comparison})
    cw.set_alarm_state(AlarmName='requests', StateValue='ALARM', StateReason='aggregated evaluation', StateReasonData=json.dumps({'recentDatapoints': points}))
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == expected)
    cw.delete_alarms(AlarmNames=['requests'])
    cleanup(api, ec2, resources)

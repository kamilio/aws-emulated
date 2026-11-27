import copy
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_autoscaling_schedules import setup, group, cleanup
from test_autoscaling_policies import policies, history, policy
from test_autoscaling_steps import step_policy
from test_autoscaling import client, wait_for
from test_instances import ec2_client
from test_launch_templates import error
from test_cloudwatch_metrics import client as cloudwatch
from test_cloudwatch_alarms import request, state
from test_applicationautoscaling_tracking import custom, points, pair, alarms
from test_applicationautoscaling_policy import repeat


def tracking(api, name='track', configuration=None, **changes):
    configuration = configuration or {'TargetValue': 50, 'CustomizedMetricSpecification': custom()}
    return api.put_scaling_policy(AutoScalingGroupName='first', PolicyName=name, PolicyType='TargetTrackingScaling', TargetTrackingConfiguration=configuration, **changes)


def test_tracking_configuration_owned_alarms_switching_and_restart(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    result = tracking(api, EstimatedInstanceWarmup=30); arn = result['PolicyARN']
    original = policies(api)[0]
    assert len(result['Alarms']) == 2
    assert original['TargetTrackingConfiguration']['DisableScaleIn'] is False
    assert original['EstimatedInstanceWarmup'] == 30
    managed = pair(cw, arn)
    assert managed['high']['EvaluationPeriods'] == 3 and managed['high']['Threshold'] == 50
    assert managed['low']['EvaluationPeriods'] == 15 and managed['low']['Threshold'] == 45
    error('ValidationError', api.execute_policy, PolicyName=arn)
    assert not policies(client(endpoint, key='111111111111')) and not policies(client(endpoint, region='us-west-2'))
    tracking(api, configuration={'TargetValue': 60, 'CustomizedMetricSpecification': custom(), 'DisableScaleIn': True}, Enabled=False)
    assert pair(cw, arn).keys() == {'high'}
    assert pair(cw, arn)['high']['AlarmName'] == managed['high']['AlarmName']
    assert pair(cw, arn)['high']['Threshold'] == 60
    assert 'EstimatedInstanceWarmup' not in policies(api)[0]
    assert policies(api)[0]['Enabled'] is False
    assert tracking(api)['PolicyARN'] == arn
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    assert {a['AlarmName'] for a in pair(cw, arn).values()} == {a['AlarmName'] for a in managed.values()}
    assert step_policy(api, name='track') == arn
    assert not alarms(cw)
    assert 'TargetTrackingConfiguration' not in policies(api)[0]
    assert tracking(api)['PolicyARN'] == arn
    # Deleting an owned alarm releases its name; a replacement must stay user-owned.
    low = pair(cw, arn)['low']['AlarmName']
    cw.delete_alarms(AlarmNames=[low])
    cw.put_metric_alarm(**request(low))
    saved = policies(api)[0]
    error('ValidationError', lambda: tracking(api, configuration={'TargetValue': 80, 'CustomizedMetricSpecification': custom()}))
    assert policies(api)[0] == saved and pair(cw, arn)['high']['Threshold'] == 50
    cw.put_metric_alarm(**request('user', AlarmActions=[arn], ActionsEnabled=False))
    api.delete_policy(PolicyName=arn)
    assert {a['AlarmName'] for a in cw.describe_alarms()['MetricAlarms']} == {low, 'user'}
    assert all(a['AlarmActions'] == [] for a in cw.describe_alarms()['MetricAlarms'])
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM autoscaling_policy_alarms').fetchone()[0] == 0
    cw.delete_alarms(AlarmNames=[low, 'user'])
    cleanup(api, ec2, resources)


def test_tracking_validation_predefined_metrics_periods_and_alarm_write_rollback(emulator):
    _, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    metric = custom(); metric['Dimensions'] += [{'Name': 'Environment', 'Value': 'local'}]
    original = tracking(api, configuration={'TargetValue': 50, 'CustomizedMetricSpecification': metric})
    before, before_alarms = policies(api), alarms(cw)
    duplicate = copy.deepcopy(metric); duplicate['Dimensions'].reverse()
    error('ValidationError', lambda: tracking(api, 'duplicate', {'TargetValue': 50, 'CustomizedMetricSpecification': duplicate}))
    for changes in [
        {'TargetValue': 0}, {'TargetValue': -1}, {'TargetValue': float('inf')},
        {'CustomizedMetricSpecification': dict(custom(), Period=20)},
        {'CustomizedMetricSpecification': dict(custom(), Statistic='Wrong')},
        {'CustomizedMetricSpecification': dict(custom(), Dimensions=[{'Name': 'x', 'Value': 'a'}, {'Name': 'x', 'Value': 'b'}])},
        {'PredefinedMetricSpecification': {'PredefinedMetricType': 'ASGAverageCPUUtilization', 'ResourceLabel': 'bad'}},
        {'PredefinedMetricSpecification': {'PredefinedMetricType': 'ALBRequestCountPerTarget', 'ResourceLabel': 'bad'}},
    ]:
        configuration = {'TargetValue': 50, 'CustomizedMetricSpecification': custom()}
        if 'PredefinedMetricSpecification' in changes: configuration.pop('CustomizedMetricSpecification')
        configuration.update(changes)
        with pytest.raises(ClientError): tracking(api, 'invalid', configuration)
        assert policies(api) == before and alarms(cw) == before_alarms
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_tracking BEFORE INSERT ON cloudwatch_alarms WHEN NEW.name LIKE '%-AlarmLow-%' BEGIN SELECT RAISE(FAIL,'injected owned alarm write'); END")
    error('InternalError', lambda: tracking(api, 'atomic', {'TargetValue': 50, 'CustomizedMetricSpecification': custom('Other')}))
    assert policies(api) == before and alarms(cw) == before_alarms
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_tracking')
    for kind, name, unit in [('ASGAverageCPUUtilization', 'CPUUtilization', 'Percent'), ('ASGAverageNetworkIn', 'NetworkIn', 'Bytes'), ('ASGAverageNetworkOut', 'NetworkOut', 'Bytes')]:
        result = tracking(api, kind, {'TargetValue': 50, 'PredefinedMetricSpecification': {'PredefinedMetricType': kind}})
        alarm = pair(cw, result['PolicyARN'])['high']
        assert alarm['Namespace'] == 'AWS/EC2' and alarm['MetricName'] == name and alarm['Unit'] == unit
        assert alarm['Dimensions'] == [{'Name': 'AutoScalingGroupName', 'Value': 'first'}]
    result = tracking(api, 'alb', {'TargetValue': 10, 'PredefinedMetricSpecification': {'PredefinedMetricType': 'ALBRequestCountPerTarget', 'ResourceLabel': 'app/local/abc/targetgroup/web/def'}})
    alarm = pair(cw, result['PolicyARN'])['high']
    assert alarm['Namespace'] == 'AWS/ApplicationELB' and alarm['Statistic'] == 'Sum'
    assert alarm['Dimensions'] == [{'Name': 'LoadBalancer', 'Value': 'app/local/abc'}, {'Name': 'TargetGroup', 'Value': 'targetgroup/web/def'}]
    for period in [10, 30, 60]:
        result = tracking(api, 'fast', {'TargetValue': 50, 'CustomizedMetricSpecification': dict(custom('Fast'), Period=period)})
        assert pair(cw, result['PolicyARN'])['high']['Period'] == period
    cleanup(api, ec2, resources)
    assert not alarms(cw)


def test_tracking_real_metrics_pending_capacity_and_acknowledgement_recovery(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    arn = tracking(api, EstimatedInstanceWarmup=0)['PolicyARN']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_tracking_ack BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'injected tracking acknowledgement'); END")
    points(cw, 100)
    wait_for(lambda: (database.parent / 'server.log').read_text(), lambda s: 'injected tracking acknowledgement' in s)
    assert group(api)['DesiredCapacity'] == 0 and not history(api)
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_tracking_ack')
    process, _, _ = emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) >= 2)
    assert group(api)['DesiredCapacity'] == 1
    tracking(api, Enabled=False)
    before = len(history(api)); repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) > before)
    assert group(api)['DesiredCapacity'] == 1 and history(api)[0]['StatusCode'] == 'Cancelled'
    cleanup(api, ec2, resources)
    assert not alarms(cw)


@pytest.mark.parametrize('remove_group', [False, True])
def test_tracking_cleanup_with_cloudwatch_omitted(emulator, remove_group):
    binary = os.environ.get('AWS_MOCK_AUTOSCALING_NO_CLOUDWATCH_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_AUTOSCALING_NO_CLOUDWATCH_BINARY')
    process, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    arn = tracking(api)['PolicyARN']
    cw.put_metric_alarm(**request('user', AlarmActions=[arn], ActionsEnabled=False))
    original = policies(api)[0]
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=binary)
    api, ec2 = client(endpoint), ec2_client(endpoint)
    assert policies(api)[0] == original
    error('NotImplemented', lambda: tracking(api))
    assert policies(api)[0] == original
    if remove_group:
        api.delete_auto_scaling_group(AutoScalingGroupName='first', ForceDelete=True)
        wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: len(rows) == 1)
    else:
        api.delete_policy(PolicyName=arn)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM autoscaling_policy_alarms').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM cloudwatch_alarms').fetchone()[0] == 1
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    assert cw.describe_alarms()['MetricAlarms'][0]['AlarmName'] == 'user'
    assert cw.describe_alarms()['MetricAlarms'][0]['AlarmActions'] == []
    cw.delete_alarms(AlarmNames=['user'])
    if remove_group:
        vpc, subnet, template = resources
        api.delete_auto_scaling_group(AutoScalingGroupName='second', ForceDelete=True)
        wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows)
        ec2.delete_launch_template(LaunchTemplateId=template); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
    else:
        cleanup(api, ec2, resources)


def test_unowned_and_edited_alarms_cannot_drive_target_tracking(emulator):
    _, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    arn = tracking(api)['PolicyARN']
    cw.put_metric_alarm(**request('user', AlarmActions=[arn], TreatMissingData='ignore'))
    cw.set_alarm_state(AlarmName='user', StateValue='ALARM', StateReason='unowned', StateReasonData='{"recentDatapoints":[100]}')
    wait_for(lambda: history(api), lambda rows: len(rows) == 1)
    assert group(api)['DesiredCapacity'] == 0
    name = pair(cw, arn)['high']['AlarmName']
    cw.put_metric_alarm(AlarmName=name, Namespace='TrackingTests', MetricName='Requests', Dimensions=custom()['Dimensions'], Statistic='Average', Period=60, EvaluationPeriods=3, Threshold=1, ComparisonOperator='GreaterThanThreshold', AlarmActions=[arn], TreatMissingData='ignore')
    cw.set_alarm_state(AlarmName=name, StateValue='ALARM', StateReason='edited threshold', StateReasonData='{"recentDatapoints":[100]}')
    wait_for(lambda: history(api), lambda rows: len(rows) == 2)
    assert group(api)['DesiredCapacity'] == 0
    tracking(api)
    points(cw, 100)
    state(cw, 'ALARM', name=name)
    repeat(database)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    cw.delete_alarms(AlarmNames=['user'])
    cleanup(api, ec2, resources)

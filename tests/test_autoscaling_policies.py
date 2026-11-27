import os
import sqlite3
import time

from test_autoscaling_schedules import setup, group, cleanup
from test_autoscaling import client, wait_for
from test_instances import ec2_client
from test_launch_templates import error
from test_cloudwatch_metrics import client as cloudwatch
from test_cloudwatch_alarms import request, datapoint, state
from test_applicationautoscaling_policy import repeat


def policy(api, name='scale', **changes):
    return api.put_scaling_policy(**dict(AutoScalingGroupName='first', PolicyName=name, AdjustmentType='ChangeInCapacity', ScalingAdjustment=1, **changes))['PolicyARN']


def policies(api, **filters):
    return api.describe_policies(**filters)['ScalingPolicies']


def history(api):
    return api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']


def test_policy_lifecycle_filters_atomic_updates_scopes_and_restart(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    arn = policy(api, Cooldown=12)
    for name in ['other', 'third']: policy(api, name)
    original = policies(api, PolicyNames=[arn])[0]
    assert original['PolicyType'] == 'SimpleScaling' and original['Enabled'] and original['Alarms'] == []
    assert original['Cooldown'] == 12 and original['ScalingAdjustment'] == 1
    page = api.describe_policies(MaxRecords=1)
    assert len(policies(api, NextToken=page['NextToken'], MaxRecords=1)) == 1
    error('ValidationError', api.describe_policies, NextToken=page['NextToken'], AutoScalingGroupName='first')
    assert len(policies(api, PolicyTypes=['SimpleScaling'])) == 3
    assert not policies(api, PolicyTypes=['StepScaling'])
    assert not policies(client(endpoint, region='us-west-2')) and not policies(client(endpoint, key='111111111111'))
    for changes in [dict(AdjustmentType='Other'), dict(AdjustmentType='ExactCapacity', ScalingAdjustment=-1), dict(Cooldown=-1), dict(PolicyType='TargetTrackingScaling'), dict(MinAdjustmentMagnitude=1), dict(EstimatedInstanceWarmup=1)]:
        args = dict(AutoScalingGroupName='first', PolicyName='scale', AdjustmentType='ChangeInCapacity', ScalingAdjustment=1, **{'Cooldown': 12})
        args.update(changes)
        error('NotImplemented' if 'PolicyType' in changes or 'EstimatedInstanceWarmup' in changes else 'ValidationError', api.put_scaling_policy, **args)
        assert policies(api, PolicyNames=['scale'])[0] == original
    with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER fail_policy BEFORE UPDATE ON autoscaling_policies BEGIN SELECT RAISE(ABORT,'injected policy update'); END")
    error('InternalError', api.put_scaling_policy, AutoScalingGroupName='first', PolicyName='scale', AdjustmentType='ExactCapacity', ScalingAdjustment=0)
    assert policies(api, PolicyNames=['scale'])[0] == original
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_policy')
    api.put_scaling_policy(AutoScalingGroupName='first', PolicyName='scale', AdjustmentType='PercentChangeInCapacity', ScalingAdjustment=10, MinAdjustmentMagnitude=2, Enabled=False)
    replaced = policies(api, PolicyNames=[arn])[0]
    assert replaced['PolicyARN'] == arn and replaced['Enabled'] is False and 'Cooldown' not in replaced
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    assert policies(api, PolicyNames=[arn])[0] == replaced
    api.delete_policy(PolicyName=arn)
    api.delete_policy(PolicyName=arn)
    assert len(policies(api)) == 2
    cleanup(api, ec2, resources)
    assert not policies(api)


def test_manual_policy_rounding_limits_default_cooldown_and_recovery(emulator):
    process, endpoint, _, api, ec2, resources = setup(emulator)
    api.update_auto_scaling_group(AutoScalingGroupName='first', MaxSize=10, DefaultCooldown=300)
    arn = policy(api)
    api.execute_policy(PolicyName=arn)
    assert group(api)['DesiredCapacity'] == 1
    error('ScalingActivityInProgress', api.execute_policy, PolicyName=arn, HonorCooldown=True)
    api.execute_policy(PolicyName=arn)  # Manual requests do not honor cooldown by default.
    assert group(api)['DesiredCapacity'] == 2
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    error('ScalingActivityInProgress', api.execute_policy, PolicyName=arn, HonorCooldown=True)
    api.set_desired_capacity(AutoScalingGroupName='first', DesiredCapacity=7)
    api.put_scaling_policy(AutoScalingGroupName='first', PolicyName='percent', AdjustmentType='PercentChangeInCapacity', ScalingAdjustment=-10, MinAdjustmentMagnitude=2, Cooldown=0, Enabled=False)
    api.execute_policy(AutoScalingGroupName='first', PolicyName='percent')
    assert group(api)['DesiredCapacity'] == 5  # Disabled policies can still be executed manually.
    api.put_scaling_policy(AutoScalingGroupName='first', PolicyName='percent', AdjustmentType='PercentChangeInCapacity', ScalingAdjustment=-30, Cooldown=0)
    api.execute_policy(AutoScalingGroupName='first', PolicyName='percent', HonorCooldown=True)
    assert group(api)['DesiredCapacity'] == 4
    api.put_scaling_policy(AutoScalingGroupName='first', PolicyName='exact', AdjustmentType='ExactCapacity', ScalingAdjustment=100, Cooldown=0)
    api.execute_policy(AutoScalingGroupName='first', PolicyName='exact', HonorCooldown=True)
    assert group(api)['DesiredCapacity'] == 10
    api.execute_policy(AutoScalingGroupName='first', PolicyName='exact')
    assert history(api)[0]['StatusCode'] == 'Cancelled'
    error('ValidationError', api.execute_policy, PolicyName='exact')
    error('ValidationError', api.execute_policy, PolicyName=arn, MetricValue=1, BreachThreshold=0)
    cleanup(api, ec2, resources)


def test_cloudwatch_metrics_cooldown_suspension_disabled_policy_and_cleanup(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    arn = policy(api, Cooldown=300)
    datapoint(cw, 10)
    cw.put_metric_alarm(**request(AlarmActions=[arn], TreatMissingData='ignore'))
    state(cw, 'ALARM')
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    assert policies(api)[0]['Alarms'][0]['AlarmName'] == 'requests'
    repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) == 2)
    assert group(api)['DesiredCapacity'] == 1 and history(api)[0]['StatusCode'] == 'Cancelled'
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    assert group(api)['DesiredCapacity'] == 1
    with sqlite3.connect(database) as db: db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.policyUntil',0,'$.lastScale',0)")
    repeat(database)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 2)
    api.suspend_processes(AutoScalingGroupName='first', ScalingProcesses=['AlarmNotification'])
    repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) == 4)
    assert 'suspended' in history(api)[0]['StatusMessage']
    api.resume_processes(AutoScalingGroupName='first', ScalingProcesses=['AlarmNotification'])
    policy(api, Cooldown=0, Enabled=False)
    repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) == 5)
    assert 'disabled' in history(api)[0]['StatusMessage']
    api.delete_policy(PolicyName=arn)
    assert cw.describe_alarms()['MetricAlarms'][0]['AlarmActions'] == []
    assert not policies(api)
    new = policy(api)
    cw.put_metric_alarm(**request(AlarmActions=[new], OKActions=[new], TreatMissingData='ignore', ActionsEnabled=False))
    cleanup(api, ec2, resources)
    alarm = cw.describe_alarms()['MetricAlarms'][0]
    assert alarm['AlarmActions'] == [] and alarm['OKActions'] == []
    cw.delete_alarms(AlarmNames=['requests'])


def test_cloudwatch_acknowledgement_and_capacity_are_atomic_across_crash(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    arn = policy(api, Cooldown=0)
    cw.put_metric_alarm(**request(AlarmActions=[arn], TreatMissingData='ignore'))
    with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'injected policy acknowledgement'); END")
    cw.set_alarm_state(AlarmName='requests', StateValue='ALARM', StateReason='execute policy')
    wait_for(lambda: (database.parent / 'server.log').read_text(), lambda text: 'injected policy acknowledgement' in text)
    assert group(api)['DesiredCapacity'] == 0 and not history(api)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0] == 1
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ack')
    process, _, _ = emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    assert len(history(api)) == 1
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    assert group(api)['DesiredCapacity'] == 1 and len(history(api)) == 1
    cw.delete_alarms(AlarmNames=['requests'])
    cleanup(api, ec2, resources)


def test_pending_alarms_resume_or_are_removed_with_scaling_modules_omitted(emulator):
    import pytest
    only_cw = os.environ.get('AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    only_asg = os.environ.get('AWS_MOCK_AUTOSCALING_NO_CLOUDWATCH_BINARY')
    restored = os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY')
    if not only_cw or not only_asg: pytest.skip('Set isolated CloudWatch and Auto Scaling binaries')
    process, endpoint, database, api, ec2, resources = setup(emulator)
    cw = cloudwatch(endpoint)
    arn = policy(api, Cooldown=0)
    cw.put_metric_alarm(**request(AlarmActions=[arn], TreatMissingData='ignore'))
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=only_cw)
    cw = cloudwatch(endpoint)
    cw.set_alarm_state(AlarmName='requests', StateValue='ALARM', StateReason='module is absent')
    time.sleep(.6)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT json_extract(document,'$.DesiredCapacity') FROM autoscaling_groups WHERE name='first'").fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0] == 1
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=restored)
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    assert len(history(api)) == 1
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=only_cw)
    cw = cloudwatch(endpoint)
    cw.set_alarm_state(AlarmName='requests', StateValue='OK', StateReason='reset')
    cw.set_alarm_state(AlarmName='requests', StateValue='ALARM', StateReason='delete while absent')
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0] == 1
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=only_asg)
    api = client(endpoint)
    assert policies(api)[0]['Alarms'][0]['AlarmName'] == 'requests'
    api.delete_policy(PolicyName=arn)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0] == 0
    process.kill(); process.wait(timeout=10)
    emulator(executable=restored)
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    assert group(api)['DesiredCapacity'] == 1 and len(history(api)) == 1
    assert cw.describe_alarms()['MetricAlarms'][0]['AlarmActions'] == []
    cw.delete_alarms(AlarmNames=['requests'])
    cleanup(api, ec2, resources)

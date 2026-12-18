import pytest

from test_autoscaling_refresh_versions import (
    client, ec2_client, error, network, record, refresh, start, wait_for,
)


@pytest.fixture
def empty_group(emulator):
    process, endpoint, _ = start(emulator)
    ec2, api = ec2_client(endpoint), client(endpoint)
    vpc, subnet, template = network(ec2)
    target = str(ec2.create_launch_template_version(
        LaunchTemplateId=template, SourceVersion='1',
        LaunchTemplateData={'InstanceType': 't3.small'},
    )['LaunchTemplateVersion']['VersionNumber'])
    api.create_auto_scaling_group(
        AutoScalingGroupName='workers', MinSize=0, MaxSize=0,
        DesiredCapacity=0, VPCZoneIdentifier=subnet,
        LaunchTemplate={'LaunchTemplateId': template, 'Version': '1'},
    )
    try:
        yield process, ec2, api, template, target
    finally:
        api.delete_auto_scaling_group(AutoScalingGroupName='workers', ForceDelete=True)
        wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows)
        ec2.delete_launch_template(LaunchTemplateId=template)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)


def test_rollback_without_active_refresh(empty_group):
    _, _, api, _, _ = empty_group
    error('ActiveInstanceRefreshNotFound', api.rollback_instance_refresh, AutoScalingGroupName='workers')
    rid = refresh(api)
    wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'Successful')
    error('ActiveInstanceRefreshNotFound', api.rollback_instance_refresh, AutoScalingGroupName='workers')
    assert record(api, rid)['Status'] == 'Successful'


@pytest.mark.parametrize('previous', ['no-desired', '$Latest', '$Default', 'omitted'])
def test_irreversible_refresh_rejection_preserves_active_refresh(empty_group, previous):
    _, _, api, template, target = empty_group
    api.suspend_processes(AutoScalingGroupName='workers', ScalingProcesses=['InstanceRefresh'])
    if previous != 'no-desired':
        specification = {'LaunchTemplateId': template}
        if previous != 'omitted':
            specification['Version'] = previous
        api.update_auto_scaling_group(AutoScalingGroupName='workers', LaunchTemplate=specification)
    desired = {} if previous == 'no-desired' else {
        'DesiredConfiguration': {'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target}},
    }
    rid = refresh(api, **desired)
    before = record(api, rid)
    group = api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    error('IrreversibleInstanceRefresh', api.rollback_instance_refresh, AutoScalingGroupName='workers')
    assert record(api, rid) == before
    assert api.describe_auto_scaling_groups()['AutoScalingGroups'][0]['LaunchTemplate'] == group['LaunchTemplate']
    error('InstanceRefreshInProgress', api.start_instance_refresh, AutoScalingGroupName='workers')
    assert api.cancel_instance_refresh(AutoScalingGroupName='workers')['InstanceRefreshId'] == rid
    assert record(api, rid)['Status'] == 'Cancelled'


def test_rollback_during_bake_survives_restart_and_restores_pinned_configuration(empty_group, emulator):
    process, ec2, api, template, target = empty_group
    rid = refresh(api, DesiredConfiguration={
        'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target},
    }, Preferences={'BakeTime': 600})
    baking = wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'Baking')
    # A moved default/latest pointer must not change the numeric rollback target.
    third = str(ec2.create_launch_template_version(
        LaunchTemplateId=template, SourceVersion=target,
        LaunchTemplateData={'InstanceType': 't3.medium'},
    )['LaunchTemplateVersion']['VersionNumber'])
    ec2.modify_launch_template(LaunchTemplateId=template, DefaultVersion=third)
    api.suspend_processes(AutoScalingGroupName='workers', ScalingProcesses=['InstanceRefresh'])
    assert api.rollback_instance_refresh(AutoScalingGroupName='workers')['InstanceRefreshId'] == rid
    assert record(api, rid)['Status'] == 'RollbackInProgress'
    error('InstanceRefreshInProgress', api.start_instance_refresh, AutoScalingGroupName='workers')
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    restarted = record(api, rid)
    assert restarted['Status'] == 'RollbackInProgress'
    assert restarted['StartTime'] == baking['StartTime']
    api.resume_processes(AutoScalingGroupName='workers', ScalingProcesses=['InstanceRefresh'])
    rolled_back = wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'RollbackSuccessful')
    details = rolled_back['RollbackDetails']
    assert rolled_back['PercentageComplete'] == 0
    assert details == restarted['RollbackDetails']
    assert details['PercentageCompleteOnRollback'] == baking['PercentageComplete']
    assert details['InstancesToUpdateOnRollback'] == baking['InstancesToUpdate']
    assert baking['StartTime'] <= details['RollbackStartTime'] <= rolled_back['EndTime']
    assert rolled_back['EndTime'] >= rolled_back['StartTime']
    group = api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    assert group['LaunchTemplate']['LaunchTemplateId'] == template
    assert group['LaunchTemplate']['Version'] == '1'
    assert group['Instances'] == []
    error('ActiveInstanceRefreshNotFound', api.rollback_instance_refresh, AutoScalingGroupName='workers')
    followup = refresh(api, Preferences={'SkipMatching': True})
    wait_for(lambda: record(api, followup), lambda row: row['Status'] == 'Successful')
    assert record(api, rid)['Status'] == 'RollbackSuccessful'


@pytest.fixture
def refresh_alarm(empty_group):
    from test_cloudwatch_metrics import client as cloudwatch_client
    from test_cloudwatch_alarms import request

    _, _, api, _, _ = empty_group
    cloudwatch = cloudwatch_client(api.meta.endpoint_url)
    name = 'refresh-health'
    cloudwatch.put_metric_alarm(**request(name, TreatMissingData='ignore'))
    cloudwatch.set_alarm_state(AlarmName=name, StateValue='OK', StateReason='healthy before refresh')
    try:
        yield cloudwatch, name
    finally:
        cloudwatch.delete_alarms(AlarmNames=[name])


@pytest.mark.parametrize('auto_rollback', [False, True])
def test_alarm_during_bake_fails_or_rolls_back(empty_group, refresh_alarm, auto_rollback):
    _, _, api, template, target = empty_group
    cloudwatch, alarm = refresh_alarm
    preferences = {
        'BakeTime': 600,
        'AutoRollback': auto_rollback,
        'AlarmSpecification': {'Alarms': [alarm]},
    }
    rid = refresh(api, DesiredConfiguration={
        'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target},
    }, Preferences=preferences)
    baking = wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'Baking')
    assert baking['Preferences']['AlarmSpecification'] == preferences['AlarmSpecification']
    assert baking['Preferences']['AutoRollback'] is auto_rollback
    cloudwatch.set_alarm_state(AlarmName=alarm, StateValue='ALARM', StateReason='unhealthy while baking')
    expected = 'RollbackSuccessful' if auto_rollback else 'Failed'
    finished = wait_for(lambda: record(api, rid), lambda row: row['Status'] == expected)
    assert finished['StartTime'] == baking['StartTime']
    assert finished['EndTime'] >= finished['StartTime']
    group = api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    assert group['Instances'] == []
    if auto_rollback:
        assert group['LaunchTemplate']['LaunchTemplateId'] == template
        assert group['LaunchTemplate']['Version'] == '1'
    error('ActiveInstanceRefreshNotFound', api.rollback_instance_refresh, AutoScalingGroupName='workers')
    cloudwatch.set_alarm_state(AlarmName=alarm, StateValue='OK', StateReason='healthy again')
    followup = refresh(api, Preferences={
        'AlarmSpecification': {'Alarms': [alarm]},
    })
    wait_for(lambda: record(api, followup), lambda row: row['Status'] == 'Successful')
    assert record(api, rid)['Status'] == expected


@pytest.mark.parametrize('auto_rollback', [False, True])
@pytest.mark.parametrize('alarm_state', ['missing', 'ALARM', 'INSUFFICIENT_DATA'])
def test_refresh_rejects_missing_or_unhealthy_alarm(empty_group, refresh_alarm, auto_rollback, alarm_state):
    _, _, api, template, target = empty_group
    cloudwatch, alarm = refresh_alarm
    if alarm_state == 'missing':
        alarm = 'missing-refresh-health'
    else:
        cloudwatch.set_alarm_state(AlarmName=alarm, StateValue=alarm_state, StateReason='unhealthy before refresh')
    before = api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    error('ValidationError', api.start_instance_refresh,
        AutoScalingGroupName='workers',
        DesiredConfiguration={'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target}},
        Preferences={'AutoRollback': auto_rollback, 'AlarmSpecification': {'Alarms': [alarm]}},
    )
    assert api.describe_instance_refreshes(AutoScalingGroupName='workers')['InstanceRefreshes'] == []
    assert api.describe_auto_scaling_groups()['AutoScalingGroups'][0]['LaunchTemplate'] == before['LaunchTemplate']


def test_cancel_suspended_rollback_releases_group(empty_group):
    _, _, api, template, target = empty_group
    group = dict(AutoScalingGroupName='workers')
    api.suspend_processes(**group, ScalingProcesses=['InstanceRefresh'])
    desired = {'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target}}
    rid = refresh(api, DesiredConfiguration=desired)
    assert api.rollback_instance_refresh(**group)['InstanceRefreshId'] == rid
    before = record(api, rid)['RollbackDetails']
    error('IrreversibleInstanceRefresh', api.rollback_instance_refresh, **group)
    error('ValidationError', api.update_auto_scaling_group, **group, **desired)
    assert api.cancel_instance_refresh(**group)['InstanceRefreshId'] == rid
    cancelled = record(api, rid)
    assert cancelled['Status'] == 'Cancelled'
    assert cancelled['RollbackDetails'] == before
    api.update_auto_scaling_group(**group, **desired)
    assert api.describe_auto_scaling_groups()['AutoScalingGroups'][0]['LaunchTemplate']['Version'] == target

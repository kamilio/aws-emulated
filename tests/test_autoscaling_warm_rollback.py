"""Refresh rollback restores both active and prepared loopback guests."""

import pytest

from test_autoscaling import wait_for
from test_autoscaling_refresh import record, refresh
from test_autoscaling_warm_runtime import (
    create, delete, group, guests, independent, members, pool, services,
)


@pytest.fixture
def versions(guests):
    s, instances, calls = guests
    api, ec2, _, _, template, _ = create(s)
    api.update_auto_scaling_group(
        AutoScalingGroupName='workers',
        LaunchTemplate={'LaunchTemplateId': template, 'Version': '1'},
    )
    target = str(ec2.create_launch_template_version(
        LaunchTemplateId=template, SourceVersion='1',
        LaunchTemplateData={'InstanceType': 't3.small'},
    )['LaunchTemplateVersion']['VersionNumber'])
    assert target == '2'
    yield api, instances, calls, template, target
    delete(api, instances)


@pytest.mark.parametrize('state', ['Running', 'Stopped'])
def test_bake_rollback_restores_live_and_warm_versions(versions, state):
    api, instances, _, template, target = versions
    args = {'AutoScalingGroupName': 'workers'}
    api.set_desired_capacity(**args, DesiredCapacity=1)
    original_live = members(api, 1)
    api.put_warm_pool(**args, PoolState=state, MaxGroupPreparedCapacity=2)
    original = {row['InstanceId'] for row in original_live + pool(api, 1, state)}
    rid = refresh(api, DesiredConfiguration={
        'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target},
    }, Preferences={'InstanceWarmup': 0, 'BakeTime': 600})
    baking = wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'Baking')
    updated = members(api, 1) + pool(api, 1, state)
    updated_ids = {row['InstanceId'] for row in updated}
    assert updated_ids.isdisjoint(original)
    assert all(row['LaunchTemplate']['Version'] == target for row in updated)
    assert all(instances[iid]['instanceType'] == 't3.small' for iid in updated_ids)
    assert baking['PercentageComplete'] == 100
    assert baking['InstancesToUpdate'] == 0

    assert api.rollback_instance_refresh(**args)['InstanceRefreshId'] == rid
    result = wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'RollbackSuccessful')
    restored_live, restored_warm = members(api, 1), pool(api, 1, state)
    restored = restored_live + restored_warm
    restored_ids = {row['InstanceId'] for row in restored}
    assert restored_ids.isdisjoint(original | updated_ids)
    assert all(row['LaunchTemplate']['Version'] == '1' for row in restored)
    assert all(instances[iid]['instanceType'] == 't3.micro' for iid in restored_ids)
    assert instances[restored_live[0]['InstanceId']]['instanceState']['name'] == 'running'
    assert instances[restored_warm[0]['InstanceId']]['instanceState']['name'] == state.lower()
    assert all(instances[iid]['instanceState']['name'] == 'terminated' for iid in original | updated_ids)
    assert group(api)['LaunchTemplate']['Version'] == '1'
    assert group(api)['DesiredCapacity'] == 1
    assert result['RollbackDetails']['PercentageCompleteOnRollback'] == 100
    assert result['RollbackDetails']['InstancesToUpdateOnRollback'] == 0
    assert result['EndTime'] >= result['RollbackDetails']['RollbackStartTime']


def test_cancel_suspended_refresh_preserves_live_and_warm_guests(versions):
    api, instances, calls, template, target = versions
    args = {'AutoScalingGroupName': 'workers'}
    api.set_desired_capacity(**args, DesiredCapacity=1)
    live = members(api, 1)
    api.put_warm_pool(**args, PoolState='Stopped', MaxGroupPreparedCapacity=2)
    warm = pool(api, 1, 'Stopped')
    api.suspend_processes(**args, ScalingProcesses=['InstanceRefresh'])
    before = len(calls)
    rid = refresh(api, DesiredConfiguration={
        'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target},
    }, Preferences={'InstanceWarmup': 0})
    assert record(api, rid)['Status'] == 'Pending'
    assert api.cancel_instance_refresh(**args)['InstanceRefreshId'] == rid
    assert record(api, rid)['Status'] == 'Cancelled'
    api.resume_processes(**args, ScalingProcesses=['InstanceRefresh'])
    assert members(api, 1) == live
    assert pool(api, 1, 'Stopped') == warm
    assert group(api)['LaunchTemplate']['Version'] == '1'
    followup = refresh(api, Preferences={'SkipMatching': True, 'InstanceWarmup': 0})
    wait_for(lambda: record(api, followup), lambda row: row['Status'] == 'Successful')
    assert members(api, 1) == live
    assert pool(api, 1, 'Stopped') == warm
    assert len(instances) == 2
    assert len(calls) == before
    assert record(api, rid)['Status'] == 'Cancelled'


def test_rollback_waits_for_warm_launch_hook(versions):
    api, instances, _, template, target = versions
    args = {'AutoScalingGroupName': 'workers'}
    api.put_warm_pool(**args, PoolState='Stopped', MaxGroupPreparedCapacity=1)
    pool(api, 1, 'Stopped')
    rid = refresh(api, DesiredConfiguration={
        'LaunchTemplate': {'LaunchTemplateId': template, 'Version': target},
    }, Preferences={'InstanceWarmup': 0, 'BakeTime': 600})
    wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'Baking')
    updated = pool(api, 1, 'Stopped')[0]['InstanceId']
    api.put_lifecycle_hook(**args, LifecycleHookName='rollback-launch',
                           LifecycleTransition='autoscaling:EC2_INSTANCE_LAUNCHING',
                           HeartbeatTimeout=300)
    api.rollback_instance_refresh(**args)
    pending = pool(api, 1, 'Pending:Wait')[0]
    assert pending['InstanceId'] != updated
    assert pending['LaunchTemplate']['Version'] == '1'
    assert instances[pending['InstanceId']]['instanceState']['name'] == 'running'
    assert record(api, rid)['Status'] == 'RollbackInProgress'
    api.complete_lifecycle_action(**args, LifecycleHookName='rollback-launch',
                                  InstanceId=pending['InstanceId'], LifecycleActionResult='CONTINUE')
    wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'RollbackSuccessful')
    assert pool(api, 1, 'Stopped')[0]['InstanceId'] == pending['InstanceId']
    assert instances[updated]['instanceState']['name'] == 'terminated'
    assert group(api)['Instances'] == []
    assert group(api)['LaunchTemplate']['Version'] == '1'
    api.delete_lifecycle_hook(**args, LifecycleHookName='rollback-launch')

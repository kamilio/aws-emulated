"""Native refresh replaces live guests before the warm pool and survives restart."""
import pytest

from test_autoscaling import wait_for
from test_autoscaling_discovered_ec2 import create, group, independent, members
from test_autoscaling_refresh import record
from test_autoscaling_warm_runtime import delete, guests, pool
from test_discovered_logs import services


@pytest.mark.parametrize('state', ['Stopped', 'Running'])
@pytest.mark.parametrize('restart', [False, True])
def test_refresh_live_then_warm_progress_restart_and_skip_matching(guests, emulator, state, restart):
    s, instances, calls = guests
    api, ec2, _, _, template, _ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    api.update_auto_scaling_group(
        **args, LaunchTemplate={'LaunchTemplateId': template, 'Version': '1'})
    api.set_desired_capacity(**args, DesiredCapacity=1)
    live = members(api, 1)[0]['InstanceId']
    api.put_warm_pool(**args, PoolState=state, MaxGroupPreparedCapacity=3)
    warm = {row['InstanceId'] for row in pool(api, 2, state)}
    assert len(instances) == 3
    version = ec2.create_launch_template_version(
        LaunchTemplateId=template, SourceVersion='1',
        LaunchTemplateData={'InstanceType': 't3.small'})['LaunchTemplateVersion']['VersionNumber']
    assert version == 2
    preferences = {'InstanceWarmup': 0, 'MinHealthyPercentage': 0,
                   'MaxHealthyPercentage': 100, 'SkipMatching': True}
    target = {'LaunchTemplate': {'LaunchTemplateId': template, 'Version': '2'}}

    # Lose the first live termination reply so progress can be observed before
    # any replacement is acknowledged, including across a process restart.
    calls.clear()
    s.hold_reply = 'terminate'
    rid = api.start_instance_refresh(
        **args, DesiredConfiguration=target, Preferences=preferences)['InstanceRefreshId']
    assert s.accepted.wait(timeout=15)
    pending = record(api, rid)
    assert pending['Status'] == 'InProgress'
    assert pending['ProgressDetails']['LivePoolProgress'] == {
        'PercentageComplete': 0, 'InstancesToUpdate': 1}
    assert pending['ProgressDetails']['WarmPoolProgress'] == {
        'PercentageComplete': 0, 'InstancesToUpdate': 2}
    assert [task['instance'] for task in calls if task['kind'] == 'terminate'] == [live]
    assert all(instances[iid]['instanceState']['name'] == state.lower() for iid in warm)
    if restart:
        s.process.kill()
        s.process.wait(timeout=10)
    s.hold_reply = None
    s.release.set()
    if restart:
        s.process, _, _ = emulator(*s.args, executable=s.binary)
        restored = record(api, rid)
        assert restored['InstanceRefreshId'] == rid
        assert restored['DesiredConfiguration'] == pending['DesiredConfiguration']

    finished = wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'Successful')
    assert finished['PercentageComplete'] == 100
    assert finished['InstancesToUpdate'] == 0
    assert finished['ProgressDetails']['LivePoolProgress'] == {
        'PercentageComplete': 100, 'InstancesToUpdate': 0}
    assert finished['ProgressDetails']['WarmPoolProgress'] == {
        'PercentageComplete': 100, 'InstancesToUpdate': 0}
    active = members(api, 1)
    prepared = pool(api, 2, state)
    replacement = {row['InstanceId'] for row in active + prepared}
    assert len(replacement) == 3
    assert not replacement & (warm | {live})
    assert all(row['LaunchTemplate']['Version'] == '2' for row in active + prepared)
    assert all(instances[iid]['instanceState']['name'] == 'terminated' for iid in warm | {live})
    assert instances[active[0]['InstanceId']]['instanceState']['name'] == 'running'
    assert all(instances[row['InstanceId']]['instanceState']['name'] == state.lower() for row in prepared)
    assert all(instances[iid]['instanceType'] == 't3.small' for iid in replacement)
    assert group(api)['DesiredCapacity'] == 1
    # The live replacement must launch before either original warm guest is removed.
    first_launch = next(index for index, task in enumerate(calls) if task['kind'] == 'launch')
    assert all(index > first_launch for index, task in enumerate(calls)
               if task['kind'] == 'terminate' and task['instance'] in warm)

    calls.clear()
    skipped = api.start_instance_refresh(
        **args, DesiredConfiguration=target, Preferences=preferences)['InstanceRefreshId']
    completed = wait_for(lambda: record(api, skipped), lambda row: row['Status'] == 'Successful')
    assert completed['ProgressDetails']['LivePoolProgress']['InstancesToUpdate'] == 0
    assert completed['ProgressDetails']['WarmPoolProgress']['InstancesToUpdate'] == 0
    assert {row['InstanceId'] for row in members(api, 1) + pool(api, 2, state)} == replacement
    assert calls == []
    delete(api, instances)


def test_abandoned_warm_replacement_retries_same_slot_before_next_termination(guests):
    s, instances, calls = guests
    api, *_ = create(s, desired=0)
    args = {'AutoScalingGroupName': 'workers'}
    api.put_warm_pool(**args, MaxGroupPreparedCapacity=2)
    original = {row['InstanceId'] for row in pool(api, 2, 'Stopped')}
    api.put_lifecycle_hook(**args, LifecycleHookName='prepare',
                           LifecycleTransition='autoscaling:EC2_INSTANCE_LAUNCHING')
    rid = api.start_instance_refresh(**args, Preferences={'InstanceWarmup': 0})['InstanceRefreshId']

    def next_wait(previous):
        rows = wait_for(lambda: api.describe_warm_pool(**args)['Instances'],
                        lambda rows: any(row['LifecycleState'] == 'Warmed:Pending:Wait'
                                         and row['InstanceId'] != previous for row in rows))
        return next(row['InstanceId'] for row in rows if row['LifecycleState'] == 'Warmed:Pending:Wait')

    def finish(iid, result):
        api.complete_lifecycle_action(**args, LifecycleHookName='prepare',
                                      InstanceId=iid, LifecycleActionResult=result)

    first = next_wait(None)
    finish(first, 'ABANDON')
    retry = next_wait(first)
    assert instances[first]['instanceState']['name'] == 'terminated'
    assert len([task for task in calls if task['kind'] == 'terminate'
                and task['instance'] in original]) == 1
    assert record(api, rid)['ProgressDetails']['WarmPoolProgress']['InstancesToUpdate'] == 2
    finish(retry, 'CONTINUE')
    last = next_wait(retry)
    assert record(api, rid)['ProgressDetails']['WarmPoolProgress'] == {
        'PercentageComplete': 50, 'InstancesToUpdate': 1}
    finish(last, 'CONTINUE')
    wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'Successful')
    assert {row['InstanceId'] for row in pool(api, 2, 'Stopped')} == {retry, last}
    delete(api, instances)


def test_restart_after_unacknowledged_warm_stop_preserves_progress(guests, emulator):
    s, instances, calls = guests
    api, *_ = create(s, desired=0)
    api.put_warm_pool(AutoScalingGroupName='workers', MaxGroupPreparedCapacity=1)
    pool(api, 1, 'Stopped')
    calls.clear()
    s.hold_reply = 'stop'
    rid = api.start_instance_refresh(AutoScalingGroupName='workers',
                                     Preferences={'InstanceWarmup': 0})['InstanceRefreshId']
    assert s.accepted.wait(timeout=15)
    assert record(api, rid)['InstancesToUpdate'] == 1
    s.process.kill()
    s.process.wait(timeout=10)
    s.hold_reply = None
    s.release.set()
    emulator(*s.args, executable=s.binary)
    result = wait_for(lambda: record(api, rid), lambda row: row['Status'] == 'Successful')
    assert result['InstancesToUpdate'] == 0
    assert [task['kind'] for task in calls] == ['terminate', 'launch', 'stop', 'stop']
    assert calls[-2]['id'] == calls[-1]['id']
    assert pool(api, 1, 'Stopped')[0]['InstanceId'] == calls[-1]['instance']
    delete(api, instances)

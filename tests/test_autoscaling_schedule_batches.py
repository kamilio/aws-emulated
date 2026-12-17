"""Native scheduler batches reuse durable admissions and report per-action failures."""
import os
import sqlite3
from datetime import timedelta

from test_autoscaling import client, wait_for
from test_instances import ec2_client
from test_launch_templates import error
from test_autoscaling_schedules import setup, cleanup, future, group, actions


def test_batch_put_delete_partial_failures_and_restart(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    start = future()
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_named_schedule BEFORE INSERT ON autoscaling_schedules WHEN NEW.name='broken' BEGIN SELECT RAISE(ABORT,'batch admission fault'); END")
    rows = [dict(ScheduledActionName='good', StartTime=start, DesiredCapacity=2),
        dict(ScheduledActionName='broken', StartTime=start+timedelta(seconds=1), DesiredCapacity=2),
        dict(ScheduledActionName='past', StartTime=future(-60), MaxSize=3),
        dict(ScheduledActionName='invalid-zone', Recurrence='0 9 * * MON-FRI', TimeZone='Mars/Olympus', MinSize=1),
        dict(ScheduledActionName='duplicate-time', StartTime=start, MaxSize=3),
        dict(ScheduledActionName='recurring', Recurrence='30 9 * * MON-FRI', TimeZone='America/New_York', MinSize=1, MaxSize=4)]
    failed = api.batch_put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledUpdateGroupActions=rows)['FailedScheduledUpdateGroupActions']
    assert [(f['ScheduledActionName'], f['ErrorCode']) for f in failed] == [('broken','InternalError'),('past','ValidationError'),('invalid-zone','ValidationError'),('duplicate-time','AlreadyExists')]
    saved = actions(api, AutoScalingGroupName='first')
    assert {a['ScheduledActionName'] for a in saved} == {'good','recurring'}
    assert all(f['ErrorMessage'] for f in failed)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_named_schedule')
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    assert actions(api, AutoScalingGroupName='first') == saved
    result = api.batch_delete_scheduled_action(AutoScalingGroupName='first', ScheduledActionNames=['good','missing','recurring'])
    assert [(f['ScheduledActionName'],f['ErrorCode']) for f in result['FailedScheduledActions']] == [('missing','ValidationError')]
    assert not actions(api)
    cleanup(api, ec2, resources)


def test_batch_envelope_validation_quota_and_same_name_updates(emulator):
    _, endpoint, _, api, ec2, resources = setup(emulator)
    start = future()
    def rows(first, count):
        return [dict(ScheduledActionName=f'action-{i}', StartTime=start+timedelta(seconds=i), MaxSize=4) for i in range(first,first+count)]
    for entries in [[], rows(0,51)]:
        error('ValidationError', api.batch_put_scheduled_update_group_action, AutoScalingGroupName='first', ScheduledUpdateGroupActions=entries)
    error('ValidationError', api.batch_delete_scheduled_action, AutoScalingGroupName='first', ScheduledActionNames=[])
    error('ValidationError', api.batch_delete_scheduled_action, AutoScalingGroupName='first', ScheduledActionNames=[str(i) for i in range(51)])
    error('ValidationError', api.batch_put_scheduled_update_group_action, AutoScalingGroupName='missing', ScheduledUpdateGroupActions=rows(0,1))
    assert not actions(api)
    for first in [0,50]:
        assert api.batch_put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledUpdateGroupActions=rows(first,50))['FailedScheduledUpdateGroupActions'] == []
    failed = api.batch_put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledUpdateGroupActions=rows(100,30))['FailedScheduledUpdateGroupActions']
    assert [(f['ScheduledActionName'],f['ErrorCode']) for f in failed] == [(f'action-{i}','LimitExceeded') for i in range(125,130)]
    original = actions(api, ScheduledActionNames=['action-0'])[0]
    assert api.batch_put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledUpdateGroupActions=[dict(rows(0,1)[0],DesiredCapacity=2)])['FailedScheduledUpdateGroupActions'] == []
    assert actions(api, ScheduledActionNames=['action-0'])[0]['ScheduledActionARN'] == original['ScheduledActionARN']
    assert not actions(client(endpoint, region='eu-west-1'))
    assert not actions(client(endpoint, key='111111111111'))
    # Identical recurring expressions have no explicit start-time conflict.
    assert api.batch_put_scheduled_update_group_action(AutoScalingGroupName='second', ScheduledUpdateGroupActions=[dict(ScheduledActionName=n, Recurrence='0 12 * * *', MaxSize=4) for n in ['one','two']])['FailedScheduledUpdateGroupActions'] == []
    cleanup(api, ec2, resources)


def test_batch_due_actions_survive_restart_and_apply_once(emulator):
    process, endpoint, _, api, ec2, resources = setup(emulator)
    first, second = future(4), future(7)
    result = api.batch_put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledUpdateGroupActions=[
        dict(ScheduledActionName='grow', StartTime=first, MinSize=2, MaxSize=3, DesiredCapacity=2),
        dict(ScheduledActionName='shrink', StartTime=second, MinSize=0, MaxSize=1, DesiredCapacity=1)])
    assert result['FailedScheduledUpdateGroupActions'] == []
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 2)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    final = group(api)
    assert (final['MinSize'],final['MaxSize']) == (0,1)
    assert not actions(api)
    assert len(api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']) == 2
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    assert group(api)['DesiredCapacity'] == 1
    assert len(api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']) == 2
    cleanup(api, ec2, resources)

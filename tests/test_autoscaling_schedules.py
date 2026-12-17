import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

from test_autoscaling import client, network, wait_for
from test_instances import ec2_client
from test_launch_templates import error


def future(seconds=3600):
    return datetime.now(timezone.utc).replace(microsecond=0) + timedelta(seconds=seconds)


def setup(emulator, *arguments):
    process, endpoint, database = emulator(*arguments, executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    vpc, subnet, template = network(ec2)
    for name in ['first', 'second']:
        api.create_auto_scaling_group(AutoScalingGroupName=name, MinSize=0, MaxSize=4, DesiredCapacity=0, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template})
        api.suspend_processes(AutoScalingGroupName=name, ScalingProcesses=['Launch'])
    return process, endpoint, database, api, ec2, (vpc, subnet, template)


def group(api, name='first'):
    return api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]


def actions(api, **kwargs):
    return api.describe_scheduled_actions(**kwargs)['ScheduledUpdateGroupActions']


def cleanup(api, ec2, resources):
    for name in ['first', 'second']:
        api.delete_auto_scaling_group(AutoScalingGroupName=name, ForceDelete=True)
    wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows)
    assert not actions(api)
    vpc, subnet, template = resources
    ec2.delete_launch_template(LaunchTemplateId=template); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_schedule_replacement_filters_pagination_scope_and_restart(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    start, end = future(), future(7200)
    for name in ['first', 'second']:
        api.put_scheduled_update_group_action(AutoScalingGroupName=name, ScheduledActionName='weekday', Recurrence='30 8 * * MON-FRI', TimeZone='America/New_York', StartTime=start, EndTime=end, MinSize=1, MaxSize=3, DesiredCapacity=2)
    first = actions(api, AutoScalingGroupName='first')[0]
    assert first['StartTime'] == first['Time'] == start and first['EndTime'] == end
    assert first['TimeZone'] == 'America/New_York' and first['DesiredCapacity'] == 2
    assert ':autoScalingGroupName/first:scheduledActionName/weekday' in first['ScheduledActionARN']
    assert len(actions(api, ScheduledActionNames=['weekday'], StartTime=start, EndTime=end)) == 2
    assert not actions(api, StartTime=end) and not actions(api, ScheduledActionNames=['missing'])
    page = api.describe_scheduled_actions(MaxRecords=1)
    assert len(page['ScheduledUpdateGroupActions']) == 1
    assert len(actions(api, MaxRecords=1, NextToken=page['NextToken'])) == 1
    error('ValidationError', api.describe_scheduled_actions, NextToken=page['NextToken'], AutoScalingGroupName='first')
    error('ValidationError', client(endpoint, key='111111111111').describe_scheduled_actions, NextToken=page['NextToken'])
    assert not actions(client(endpoint, region='us-west-2'))
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='weekday', Recurrence='0 0 1 * *', MaxSize=5)
    replaced = actions(api, AutoScalingGroupName='first')[0]
    assert replaced['ScheduledActionARN'] == first['ScheduledActionARN']
    assert replaced['Recurrence'] == '0 0 1 * *' and replaced['MaxSize'] == 5
    assert not set(replaced).intersection({'MinSize', 'DesiredCapacity', 'EndTime', 'TimeZone'})
    assert replaced['StartTime'] > datetime.now(timezone.utc)
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    assert actions(api, AutoScalingGroupName='first')[0] == replaced
    api.delete_scheduled_action(AutoScalingGroupName='first', ScheduledActionName='weekday')
    error('ValidationError', api.delete_scheduled_action, AutoScalingGroupName='first', ScheduledActionName='weekday')
    assert len(actions(api)) == 1
    cleanup(api, ec2, resources)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM autoscaling_schedules').fetchone()[0] == 0


def test_schedule_validation_and_admission_rollback(emulator):
    _, _, database, api, ec2, resources = setup(emulator)
    args = dict(AutoScalingGroupName='first', ScheduledActionName='atomic', StartTime=future(), MaxSize=2)
    api.put_scheduled_update_group_action(**args)
    saved = actions(api)
    for changes in [dict(MinSize=3), dict(DesiredCapacity=3), dict(MaxSize=-1), dict(StartTime=future(-20)), dict(EndTime=future(10)), dict(Recurrence='cron(0 * * * ? *)'), dict(Recurrence='0 25 * * *'), dict(Recurrence='0 0 ? * *'), dict(TimeZone='Mars/Olympus'), dict(Time=future(100))]:
        error('ValidationError', api.put_scheduled_update_group_action, **{**args, **changes})
        assert actions(api) == saved
    error('ValidationError', api.put_scheduled_update_group_action, AutoScalingGroupName='first', ScheduledActionName='empty', StartTime=future())
    error('ValidationError', api.put_scheduled_update_group_action, **{**args, 'AutoScalingGroupName': 'absent'})
    with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER fail_schedule BEFORE INSERT ON autoscaling_schedules BEGIN SELECT RAISE(ABORT,'injected schedule admission'); END")
    error('InternalError', api.put_scheduled_update_group_action, **{**args, 'ScheduledActionName': 'rolled-back', 'StartTime': future(7200)})
    assert actions(api) == saved
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_schedule')
    cleanup(api, ec2, resources)


def test_due_schedules_clamp_capacity_and_skip_suspended_occurrences(emulator):
    _, _, _, api, ec2, resources = setup(emulator)
    start = future(3)
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='minimum', StartTime=start, MinSize=2)
    wait_for(lambda: group(api), lambda row: row['DesiredCapacity'] == 2)
    assert group(api)['MinSize'] == 2 and not actions(api)
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='lower', StartTime=future(3), MinSize=0, MaxSize=1)
    wait_for(lambda: group(api), lambda row: row['DesiredCapacity'] == 1)
    api.suspend_processes(AutoScalingGroupName='first', ScalingProcesses=['ScheduledActions'])
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='skipped', StartTime=future(3), DesiredCapacity=0)
    wait_for(lambda: actions(api), lambda rows: not rows)
    api.resume_processes(AutoScalingGroupName='first', ScalingProcesses=['ScheduledActions'])
    assert group(api)['DesiredCapacity'] == 1
    activity = api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']
    assert [a['StatusCode'] for a in activity] == ['Cancelled', 'Successful', 'Successful']
    assert 'skipped' in activity[0]['Cause']
    cleanup(api, ec2, resources)


def test_schedule_checkpoint_and_capacity_commit_together_across_crash(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_schedule BEFORE DELETE ON autoscaling_schedules BEGIN SELECT RAISE(ABORT,'injected schedule completion'); END")
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='durable', Time=future(3), DesiredCapacity=2)
    wait_for(lambda: (database.parent / 'server.log').read_text(), lambda log: 'injected schedule completion' in log)
    assert group(api)['DesiredCapacity'] == 0 and len(actions(api)) == 1
    assert not api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_schedule')
    process, _, _ = emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    wait_for(lambda: group(api), lambda row: row['DesiredCapacity'] == 2)
    assert not actions(api)
    assert len(api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']) == 1
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    assert group(api)['DesiredCapacity'] == 2
    assert len(api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']) == 1
    cleanup(api, ec2, resources)


def test_recurring_start_time_runs_once_then_advances_and_expiry_cleans_up(emulator):
    _, _, database, api, ec2, resources = setup(emulator)
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='repeat', StartTime=future(3), Recurrence='0 0 1 * *', DesiredCapacity=1)
    wait_for(lambda: group(api), lambda row: row['DesiredCapacity'] == 1)
    row = actions(api)[0]
    assert row['StartTime'] > future(5)
    api.set_desired_capacity(AutoScalingGroupName='first', DesiredCapacity=0)
    time.sleep(.5)
    assert group(api)['DesiredCapacity'] == 0
    assert len(api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']) == 1
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_schedules SET document=json_set(document,'$.EndTime',?)", (future(-2).isoformat(),))
    wait_for(lambda: actions(api), lambda rows: not rows)
    assert group(api)['DesiredCapacity'] == 0
    cleanup(api, ec2, resources)


def test_missed_recurring_actions_apply_in_latest_occurrence_order(emulator):
    process, endpoint, database, api, ec2, resources = setup(emulator)
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    for name, minutes, capacity in [('older', 10, 1), ('newer', 5, 2)]:
        at = now - timedelta(minutes=minutes)
        api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName=name, Recurrence=f'{at.minute} {at.hour} * * *', DesiredCapacity=capacity)
    process.kill(); process.wait(timeout=10)
    # Both schedules were offline. The newer occurrence has an older original due time.
    with sqlite3.connect(database) as db:
        for name, days, minutes in [('older', 1, 10), ('newer', 2, 5)]:
            at = now - timedelta(days=days, minutes=minutes)
            db.execute("UPDATE autoscaling_schedules SET due=?,document=json_set(document,'$.StartTime',?,'$.Time',?) WHERE name=?", (int(at.timestamp()), at.isoformat(), at.isoformat(), name))
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    wait_for(lambda: group(api), lambda row: row['DesiredCapacity'] == 2)
    activity = api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']
    assert [row['Description'] for row in activity] == ['Scheduled action newer', 'Scheduled action older']
    assert all(row['StartTime'] > datetime.now(timezone.utc) for row in actions(api))
    cleanup(api, ec2, resources)


def test_pending_schedule_is_preserved_while_only_s3_is_enabled(emulator):
    import pytest
    s3 = os.environ.get('AWS_MOCK_S3_BINARY')
    if not s3: pytest.skip('Set AWS_MOCK_S3_BINARY to an S3-only executable')
    process, endpoint, database, api, ec2, resources = setup(emulator)
    api.put_scheduled_update_group_action(AutoScalingGroupName='first', ScheduledActionName='after-module-restore', StartTime=future(3), DesiredCapacity=1)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=s3)
    time.sleep(4)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT json_extract(document,'$.DesiredCapacity') FROM autoscaling_groups WHERE name='first'").fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM autoscaling_schedules').fetchone()[0] == 1
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2 = client(endpoint), ec2_client(endpoint)
    wait_for(lambda: group(api), lambda row: row['DesiredCapacity'] == 1)
    assert not actions(api)
    assert len(api.describe_scaling_activities(AutoScalingGroupName='first')['Activities']) == 1
    cleanup(api, ec2, resources)

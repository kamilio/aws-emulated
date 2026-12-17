import json

import pytest

from test_scheduler import boot, config, error
from test_sns import client as service
from test_stepfunctions import client, finished, machine, start


def task(operation, parameters, **options):
    return dict(Type='Task', Resource='arn:aws:states:::aws-sdk:scheduler:' + operation,
                Parameters=parameters, **options)


def test_scheduler_workflow_schedule_group_and_tag_lifecycle(emulator):
    _, endpoint, _ = boot(emulator)
    api, scheduler = client(endpoint), service(endpoint, 'scheduler')
    request = config(GroupName='workflow', State='DISABLED', Description='original')
    updated = config(GroupName='workflow', State='DISABLED')
    updated['ScheduleExpression'] = 'rate(2 hours)'
    states = {
        'Group': task('createScheduleGroup', {'Name': 'workflow', 'Tags': [{'Key': 'env', 'Value': 'dev'}]},
                      ResultPath='$.group', Next='Tag'),
        'Tag': task('tagResource', {'ResourceArn.$': '$.group.ScheduleGroupArn',
                                   'Tags': [{'Key': 'env', 'Value': 'test'}, {'Key': 'team', 'Value': 'infra'}]},
                    ResultPath=None, Next='Untag'),
        'Untag': task('untagResource', {'ResourceArn.$': '$.group.ScheduleGroupArn', 'TagKeys': ['team']},
                      ResultPath=None, Next='Tags'),
        'Tags': task('listTagsForResource', {'ResourceArn.$': '$.group.ScheduleGroupArn'},
                     ResultPath='$.tags', Next='GetGroup'),
        'GetGroup': task('getScheduleGroup', {'Name': 'workflow'}, ResultPath='$.groupInfo', Next='Create'),
        'Create': task('createSchedule', request, ResultPath='$.created', Next='Get'),
        'Get': task('getSchedule', {'Name': 'job', 'GroupName': 'workflow'}, ResultPath='$.before', Next='Update'),
        'Update': task('updateSchedule', updated, ResultPath='$.updated', Next='ReadUpdate'),
        'ReadUpdate': task('getSchedule', {'Name': 'job', 'GroupName': 'workflow'}, ResultPath='$.after', Next='Delete'),
        'Delete': task('deleteSchedule', {'Name': 'job', 'GroupName': 'workflow'}, ResultPath=None, Next='List'),
        'List': task('listSchedules', {'GroupName': 'workflow'}, ResultPath='$.remaining', Next='DeleteGroup'),
        'DeleteGroup': task('deleteScheduleGroup', {'Name': 'workflow'}, ResultPath=None, End=True),
    }
    arn = machine(api, states, type='STANDARD')['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output['tags']['Tags'] == [{'Key': 'env', 'Value': 'test'}]
    assert output['groupInfo']['Arn'] == output['group']['ScheduleGroupArn']
    assert output['groupInfo']['Name'] == 'workflow'
    assert output['created']['ScheduleArn'] == output['updated']['ScheduleArn'] == output['after']['Arn']
    assert output['before']['Description'] == 'original'
    assert output['after']['ScheduleExpression'] == 'rate(2 hours)'
    assert output['after']['State'] == 'DISABLED'
    assert 'Description' not in output['after']
    assert output['after']['CreationDate'] == output['before']['CreationDate']
    assert output['remaining']['Schedules'] == []
    error('ResourceNotFoundException', scheduler.get_schedule, Name='job', GroupName='workflow')
    error('ResourceNotFoundException', scheduler.get_schedule_group, Name='workflow')


def test_scheduler_workflow_paginates_schedules_and_groups(emulator):
    _, endpoint, _ = boot(emulator)
    api = client(endpoint)
    states = {
        'GroupA': task('createScheduleGroup', {'Name': 'workflow-a'}, ResultPath=None, Next='GroupB'),
        'GroupB': task('createScheduleGroup', {'Name': 'workflow-b'}, ResultPath=None, Next='ScheduleA'),
        'ScheduleA': task('createSchedule', config('alpha', GroupName='workflow-a', State='DISABLED'),
                          ResultPath=None, Next='ScheduleB'),
        'ScheduleB': task('createSchedule', config('beta', GroupName='workflow-a', State='DISABLED'),
                          ResultPath=None, Next='Schedules'),
        'Schedules': task('listSchedules', {'GroupName': 'workflow-a', 'MaxResults': 1},
                          ResultPath='$.schedules', Next='MoreSchedules'),
        'MoreSchedules': task('listSchedules', {'GroupName': 'workflow-a', 'MaxResults': 1,
                                               'NextToken.$': '$.schedules.NextToken'},
                              ResultPath='$.moreSchedules', Next='Groups'),
        'Groups': task('listScheduleGroups', {'NamePrefix': 'workflow-', 'MaxResults': 1},
                       ResultPath='$.groups', Next='MoreGroups'),
        'MoreGroups': task('listScheduleGroups', {'NamePrefix': 'workflow-', 'MaxResults': 1,
                                                 'NextToken.$': '$.groups.NextToken'},
                           ResultPath='$.moreGroups', End=True),
    }
    arn = machine(api, states, type='STANDARD')['stateMachineArn']
    output = json.loads(finished(api, start(api, arn))['output'])
    assert [v['Name'] for page in ['schedules', 'moreSchedules'] for v in output[page]['Schedules']] == ['alpha', 'beta']
    assert [v['Name'] for page in ['groups', 'moreGroups'] for v in output[page]['ScheduleGroups']] == ['workflow-a', 'workflow-b']
    assert 'NextToken' not in output['moreSchedules']
    assert 'NextToken' not in output['moreGroups']


@pytest.mark.parametrize('operation,parameters', [
    ('getSchedule', {'Name': 'missing'}),
    ('getScheduleGroup', {'Name': 'missing'}),
    ('listTagsForResource', {'ResourceArn': 'arn:aws:scheduler:us-east-1:000000000000:schedule-group/missing'}),
])
def test_scheduler_workflow_catches_resource_not_found(emulator, operation, parameters):
    _, endpoint, _ = boot(emulator)
    api = client(endpoint)
    arn = machine(api, {
        'Missing': task(operation, parameters, Next='Unexpected', Catch=[{
            'ErrorEquals': ['Scheduler.ResourceNotFoundException'], 'ResultPath': '$.failure', 'Next': 'Caught',
        }]),
        'Unexpected': {'Type': 'Fail'},
        'Caught': {'Type': 'Pass', 'End': True},
    }, type='STANDARD')['stateMachineArn']
    output = json.loads(finished(api, start(api, arn, {'original': True}))['output'])
    assert output['original'] is True
    assert output['failure']['Error'] == 'Scheduler.ResourceNotFoundException'
    assert output['failure']['Cause']


def test_one_time_callback_survives_restart_and_deletes_schedule(emulator):
    from datetime import datetime, timedelta, timezone
    from test_scheduler import wait
    from test_sns import queue, messages
    from test_stepfunctions import wait_for_history

    process, endpoint, _ = boot(emulator)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, target = queue(sqs, 'cleanup')
    request = config(target=target, ActionAfterCompletion='DELETE')
    due = datetime.now(timezone.utc) + timedelta(seconds=5)
    request['ScheduleExpression'] = due.strftime('at(%Y-%m-%dT%H:%M:%S)')
    del request['Target']['Input']
    request['Target']['Input.$'] = '$$.Task.Token'
    arn = machine(api, {'Defer': task('createSchedule.waitForTaskToken', request,
        TimeoutSeconds=60, HeartbeatSeconds=30, End=True)})['stateMachineArn']
    execution = start(api, arn)
    events = wait_for_history(api, execution, 'TaskSubmitted')
    scheduled = next(e['taskScheduledEventDetails'] for e in events if e['type'] == 'TaskScheduled')
    assert scheduled['resource'] == 'createSchedule.waitForTaskToken'
    assert scheduled['resourceType'] == 'aws-sdk:scheduler'
    process.kill()
    process.wait(timeout=10)
    emulator()
    token = messages(sqs, url, wait=10)[0]['Body']
    wait(lambda: not service(endpoint, 'scheduler').list_schedules()['Schedules'])
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    api.send_task_heartbeat(taskToken=token)
    api.send_task_success(taskToken=token, output='{"removed": 4}')
    assert json.loads(finished(api, execution)['output']) == {'removed': 4}
    assert not messages(sqs, url, wait=1)


def test_express_scheduler_sdk_iso_dates_and_idempotency(emulator):
    from datetime import datetime, timedelta, timezone

    _, endpoint, _ = boot(emulator)
    api, scheduler = client(endpoint), service(endpoint, 'scheduler')
    begin = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(hours=1)
    end = begin + timedelta(days=2)
    request = config(State='DISABLED', StartDate=begin.isoformat(), EndDate=end.isoformat(),
                     ClientToken='deferred-cleanup')
    arn = machine(api, {'Plan': task('createSchedule', request, End=True)}, type='EXPRESS')['stateMachineArn']
    results = [api.start_sync_execution(stateMachineArn=arn) for _ in range(2)]
    saved = scheduler.get_schedule(Name='job')
    assert saved['StartDate'] == begin and saved['EndDate'] == end
    assert all(json.loads(r['output'])['ScheduleArn'] == saved['Arn'] for r in results)
    assert len(scheduler.list_schedules()['Schedules']) == 1


def test_scheduler_task_resumes_without_orphaned_schedules(emulator):
    import os
    import sqlite3
    from test_scheduler import wait
    from test_stepfunctions import wait_for_history

    only = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not only:
        pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, database = emulator(executable=only)
    api = client(endpoint)
    request = config(State='DISABLED', ClientToken='job-1')
    arn = machine(api, {'Plan': task('createSchedule', request, End=True)})['stateMachineArn']
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskStateEntered')
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_plan BEFORE INSERT ON stepfunctions_history
            WHEN json_extract(NEW.document,'$.type')='TaskSucceeded'
            BEGIN SELECT RAISE(ABORT,'plan checkpoint failed'); END""")
    boot(emulator)
    wait(lambda: 'plan checkpoint failed' in (database.parent / 'server.log').read_text())
    scheduler = service(endpoint, 'scheduler')
    assert scheduler.list_schedules()['Schedules'] == []
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM scheduler_tokens WHERE token='job-1'").fetchone() == (0,)
        db.execute('DROP TRIGGER reject_plan')
    output = json.loads(finished(api, execution)['output'])
    assert scheduler.get_schedule(Name='job')['Arn'] == output['ScheduleArn']


def test_all_scheduler_sdk_actions_validate_and_express_rejects_callbacks(emulator):
    _, endpoint, _ = boot(emulator)
    api = client(endpoint)
    operations = service(endpoint, 'scheduler').meta.service_model.operation_names
    states = {}
    for op in operations:
        if states:
            states[next(reversed(states))]['Next'] = op
        states[op] = task(op[0].lower() + op[1:], {})
    states[operations[-1]]['End'] = True
    definition = json.dumps({'StartAt': operations[0], 'States': states})
    assert api.validate_state_machine_definition(definition=definition)['result'] == 'OK'
    states['CreateSchedule']['Resource'] += '.waitForTaskToken'
    definition = json.dumps({'StartAt': operations[0], 'States': states})
    assert api.validate_state_machine_definition(definition=definition, type='EXPRESS')['result'] == 'FAIL'

import json
import os
import sqlite3
import time
from datetime import datetime, timezone

import pytest
import requests
from botocore.exceptions import ClientError

from test_sns import client, messages, queue

ROLE = 'arn:aws:iam::000000000000:role/scheduler'
QUEUE = 'arn:aws:sqs:us-east-1:000000000000:scheduled'


def boot(emulator):
    result = emulator(executable=os.environ.get('AWS_MOCK_SCHEDULER_BINARY'))
    if 'iam' in requests.get(result[1] + '/health', timeout=5).json()['services']:
        execution_role(result[1])
    return result


def execution_role(endpoint, account='test', region='us-east-1'):
    iam = client(endpoint, 'iam', account=account, region=region)
    try:
        return iam.get_role(RoleName='scheduler')['Role']['Arn']
    except iam.exceptions.NoSuchEntityException:
        pass
    principal = 'scheduler.amazonaws.com.cn' if region.startswith('cn-') else 'scheduler.amazonaws.com'
    role = iam.create_role(RoleName='scheduler', AssumeRolePolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Principal': {'Service': principal}, 'Action': 'sts:AssumeRole'}]}))['Role']['Arn']
    iam.put_role_policy(RoleName='scheduler', PolicyName='targets', PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': ['sqs:SendMessage', 'sns:Publish', 'lambda:InvokeFunction', 'states:StartExecution', 'kinesis:PutRecord', 'events:PutEvents', 'ecs:RunTask', 'ecs:TagResource', 'iam:PassRole'], 'Resource': '*'}]}))
    return role


def config(name='job', target=QUEUE, **kwargs):
    return dict(Name=name, ScheduleExpression='rate(1 hour)',
                FlexibleTimeWindow={'Mode': 'OFF'},
                Target={'Arn': target, 'RoleArn': ROLE, 'Input': '{"hello":"scheduled"}'}, **kwargs)


def error(code, method, **kwargs):
    with pytest.raises(ClientError) as caught:
        method(**kwargs)
    assert caught.value.response['Error']['Code'] == code, caught.value


def wait(predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(.05)
    raise AssertionError('Timed out waiting for Scheduler')


def describe(api, **kwargs):
    result = api.get_schedule(**kwargs)
    result.pop("ResponseMetadata")
    return result


def records(database, sql, parameters=()):
    with sqlite3.connect(database) as db:
        return db.execute(sql, parameters).fetchall()


def execute(database, sql, parameters=()):
    with sqlite3.connect(database) as db:
        db.execute(sql, parameters)


def test_scheduler_groups_tags_defaults_idempotency_pagination_scope_and_restart(emulator):
    process, endpoint, database = boot(emulator)
    api = client(endpoint, 'scheduler')
    assert [v['Name'] for v in api.list_schedule_groups()['ScheduleGroups']] == ['default']
    group = api.create_schedule_group(Name='jobs', ClientToken='group-request', Tags=[{'Key': 'env', 'Value': 'dev'}])['ScheduleGroupArn']
    assert api.create_schedule_group(Name='jobs', ClientToken='group-request', Tags=[{'Key': 'env', 'Value': 'dev'}])['ScheduleGroupArn'] == group
    error('ConflictException', api.create_schedule_group, Name='jobs', ClientToken='another-request')
    error('ConflictException', api.create_schedule_group, Name='different', ClientToken='group-request')
    api.tag_resource(ResourceArn=group, Tags=[{'Key': 'env', 'Value': 'test'}, {'Key': 'team', 'Value': 'infra'}])
    api.untag_resource(ResourceArn=group, TagKeys=['team'])
    assert api.list_tags_for_resource(ResourceArn=group)['Tags'] == [{'Key': 'env', 'Value': 'test'}]
    request = config(GroupName='jobs', State='DISABLED', Description='old', ClientToken='create-request')
    arn = api.create_schedule(**request)['ScheduleArn']
    assert api.create_schedule(**request)['ScheduleArn'] == arn
    error('ConflictException', api.create_schedule, **dict(request, Description='different'))
    first = describe(api, Name='job', GroupName='jobs')
    assert first['Arn'] == arn and first['ScheduleExpressionTimezone'] == 'UTC' and first['ActionAfterCompletion'] == 'NONE'
    # Update is a replacement of configuration; unspecified optional fields reset.
    updated = config(GroupName='jobs', State='DISABLED')
    api.update_schedule(**updated)
    current = describe(api, Name='job', GroupName='jobs')
    assert 'Description' not in current and current['CreationDate'] == first['CreationDate']
    for name in ['alpha', 'beta', 'gamma']:
        api.create_schedule(**config(name, GroupName='jobs', State='DISABLED'))
    page = api.list_schedules(GroupName='jobs', MaxResults=2)
    assert [v['Name'] for v in page['Schedules']] == ['alpha', 'beta']
    assert all(set(v['Target']) == {'Arn'} for v in page['Schedules'])
    assert len(api.list_schedules(GroupName='jobs', NextToken=page['NextToken'])['Schedules']) == 2
    error('ValidationException', api.list_schedules, GroupName='jobs', NamePrefix='x', NextToken=page['NextToken'])
    for other in [client(endpoint, 'scheduler', account='123456789012'), client(endpoint, 'scheduler', region='eu-west-1')]:
        assert other.list_schedules()['Schedules'] == []
        error('ResourceNotFoundException', other.get_schedule, Name='job', GroupName='jobs')
        error('ResourceNotFoundException', other.list_tags_for_resource, ResourceArn=group)
    process.kill(); process.wait(timeout=15); boot(emulator)
    assert describe(api, Name='job', GroupName='jobs') == current
    error('ValidationException', api.delete_schedule_group, Name='default')
    api.delete_schedule_group(Name='jobs', ClientToken='delete-jobs')
    api.create_schedule_group(Name='jobs')
    api.delete_schedule_group(Name='jobs', ClientToken='delete-jobs')
    assert api.get_schedule_group(Name='jobs')['Name'] == 'jobs'
    api.delete_schedule_group(Name='jobs')
    assert not api.list_schedules()['Schedules']
    assert not records(database, 'SELECT * FROM scheduler_deliveries')


def test_scheduler_update_and_delete_retries_preserve_later_changes(emulator):
    _, endpoint, _ = boot(emulator)
    api = client(endpoint, 'scheduler')
    api.create_schedule(**config(State='DISABLED'))
    update = config(State='DISABLED', Description='first edit', ClientToken='update-request')
    arn = api.update_schedule(**update)['ScheduleArn']
    api.update_schedule(**dict(update, Description='later edit', ClientToken='later-update'))
    current = describe(api, Name='job')
    assert api.update_schedule(**update)['ScheduleArn'] == arn
    assert describe(api, Name='job') == current
    error('ConflictException', api.update_schedule, **dict(update, Description='changed retry'))
    assert describe(api, Name='job') == current

    delete = dict(Name='job', ClientToken='delete-request')
    api.delete_schedule(**delete)
    api.delete_schedule(**delete)
    assert api.update_schedule(**update)['ScheduleArn'] == arn
    error('ResourceNotFoundException', api.get_schedule, Name='job')
    api.create_schedule(**config(State='DISABLED', Description='recreated'))
    recreated = describe(api, Name='job')
    api.delete_schedule(**delete)
    assert api.update_schedule(**update)['ScheduleArn'] == arn
    assert describe(api, Name='job') == recreated
    error('ConflictException', api.delete_schedule, **dict(delete, Name='different'))
    assert describe(api, Name='job') == recreated


def test_scheduler_validates_before_replacing_existing_configuration(emulator):
    _, endpoint, _ = boot(emulator)
    api = client(endpoint, 'scheduler')
    request = config(State='DISABLED')
    api.create_schedule(**request)
    original = describe(api, Name='job')
    invalid = [
        {'ScheduleExpression': 'rate(1 second)'}, {'ScheduleExpression': 'cron(* * * * * *)'},
        {'ScheduleExpression': 'at(2026-02-30T12:00:00)'}, {'ScheduleExpressionTimezone': 'Moon/Base'},
        {'State': 'BROKEN'}, {'ActionAfterCompletion': 'DROP'},
        {'StartDate': datetime(2026, 12, 2, tzinfo=timezone.utc), 'EndDate': datetime(2026, 12, 1, tzinfo=timezone.utc)},
        {'FlexibleTimeWindow': {'Mode': 'OFF', 'MaximumWindowInMinutes': 10}},
        {'FlexibleTimeWindow': {'Mode': 'FLEXIBLE'}},
        {'Target': dict(request['Target'], RoleArn='arn:aws:iam::123456789012:role/wrong')},
        {'Target': dict(request['Target'], Arn='arn:aws:sqs:eu-west-1:000000000000:wrong')},
        {'Target': dict(request['Target'], DeadLetterConfig={'Arn': QUEUE + '.fifo'})},
        {'Target': dict(request['Target'], Arn='arn:aws:lambda:us-east-1:000000000000:function:work', Input='not JSON')},
    ]
    for change in invalid:
        error('ValidationException', api.update_schedule, **dict(request, **change))
        assert describe(api, Name='job') == original
    error('ResourceNotFoundException', api.create_schedule, **config('absent', GroupName='absent'))
    error('NotImplemented', api.update_schedule, **dict(request, KmsKeyArn='arn:aws:kms:us-east-1:000000000000:key/local'))


def test_scheduler_real_one_time_delivery_context_and_auto_delete(emulator):
    _, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'scheduled')
    due = int(time.time()) + 2
    request = config(target=arn, ClientToken='once', ActionAfterCompletion='DELETE')
    request['ScheduleExpression'] = datetime.fromtimestamp(due, timezone.utc).strftime('at(%Y-%m-%dT%H:%M:%S)')
    request['Target']['Input'] = json.dumps({'schedule': '<aws.scheduler.schedule-arn>', 'time': '<aws.scheduler.scheduled-time>', 'attempt': '<aws.scheduler.attempt-number>', 'execution': '<aws.scheduler.execution-id>'})
    request['Target']['Input'] = request['Target']['Input'].replace('<', r'\u003c').replace('>', r'\u003e')
    untouched = ', \"large\" : 1234567890123456789012345678901234567890 }'
    request['Target']['Input'] = request['Target']['Input'][:-1] + untouched
    schedule = api.create_schedule(**request)['ScheduleArn']
    raw = messages(sqs, url, wait=5)[0]['Body']
    assert raw.endswith(untouched)
    body = json.loads(raw)
    assert body['schedule'] == schedule and body['time'] == datetime.fromtimestamp(due, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    assert body['attempt'] == '1' and len(body['execution']) == 16
    wait(lambda: not api.list_schedules()['Schedules'])
    assert api.create_schedule(**request)['ScheduleArn'] == schedule  # Token replay does not recreate a completed schedule.
    assert not api.list_schedules()['Schedules']
    assert not records(database, 'SELECT * FROM scheduler_deliveries')


def test_scheduler_delivery_checkpoint_rollback_restart_and_updated_target_snapshot(emulator):
    process, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'scheduled')
    request = config(target=arn, State='DISABLED')
    api.create_schedule(**request)
    # Fail after the downstream send; the target write and acknowledgement must roll back together.
    execute(database, "CREATE TRIGGER reject_scheduler_ack BEFORE DELETE ON scheduler_deliveries BEGIN SELECT RAISE(FAIL,'injected scheduler ack failure'); END")
    api.update_schedule(**dict(request, State='ENABLED'))
    wait(lambda: 'injected scheduler ack failure' in (database.parent / 'server.log').read_text())
    assert not sqs.receive_message(QueueUrl=url).get('Messages')
    process.kill(); process.wait(timeout=15)
    execute(database, 'DROP TRIGGER reject_scheduler_ack')
    process, _, _ = boot(emulator)
    assert messages(sqs, url)[0]['Body'] == request['Target']['Input']
    due = records(database, 'SELECT due FROM scheduler_schedules')[0][0]
    process.kill(); process.wait(timeout=15); boot(emulator)
    assert records(database, 'SELECT due FROM scheduler_schedules')[0][0] == due
    assert not sqs.receive_message(QueueUrl=url).get('Messages')
    # The recurrence retains its anchor when only the payload changes.
    request['Target']['Input'] = 'changed'
    api.update_schedule(**dict(request, State='ENABLED'))
    assert records(database, 'SELECT due FROM scheduler_schedules')[0][0] == due
    execute(database, 'UPDATE scheduler_schedules SET due=?', (time.time()-7205,))
    assert messages(sqs, url)[0]['Body'] == 'changed'
    assert records(database, 'SELECT due FROM scheduler_schedules')[0][0] > time.time()
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_scheduler_retry_deadletter_recovery_keeps_terminal_request(emulator):
    process, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    request = config()
    request['Target']['Input'] = 'attempt=<aws.scheduler.attempt-number>;id=<aws.scheduler.execution-id>'
    request['Target']['RetryPolicy'] = {'MaximumRetryAttempts': 1}
    request['Target']['DeadLetterConfig'] = {'Arn': 'arn:aws:sqs:us-east-1:000000000000:dead'}
    api.create_schedule(**request)
    wait(lambda: records(database, 'SELECT terminal FROM scheduler_deliveries WHERE terminal IS NOT NULL'))
    terminal = json.loads(records(database, 'SELECT terminal FROM scheduler_deliveries')[0][0])
    assert terminal['Request']['MessageBody'].startswith('attempt=2;id=')
    process.kill(); process.wait(timeout=15)
    process, _, _ = boot(emulator)
    # Creating the original target now must not replay the exhausted request.
    original, _ = queue(sqs, 'scheduled')
    dead, _ = queue(sqs, 'dead')
    result = messages(sqs, dead, wait=5)[0]
    assert json.loads(result['Body']) == terminal['Request']
    attrs = {k: v['StringValue'] for k, v in result['MessageAttributes'].items()}
    assert attrs == terminal['Attributes'] and attrs['RETRY_ATTEMPTS'] == '1'
    assert not sqs.receive_message(QueueUrl=original).get('Messages')
    assert not records(database, 'SELECT * FROM scheduler_deliveries')


def test_scheduler_pending_delivery_preserves_snapshot_and_delete_cancels(emulator):
    _, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    api.create_schedule_group(Name='snapshot')
    request = config(GroupName='snapshot')
    request['Target']['Input'] = 'original'
    api.create_schedule(**request)
    wait(lambda: records(database, 'SELECT attempts FROM scheduler_deliveries WHERE attempts>0'))
    request['Target']['Input'] = 'replacement'
    api.update_schedule(**request)
    url, _ = queue(sqs, 'scheduled')
    assert messages(sqs, url, wait=5)[0]['Body'] == 'original'
    sqs.delete_queue(QueueUrl=url)
    execute(database, 'UPDATE scheduler_schedules SET due=?', (time.time()-1,))
    wait(lambda: records(database, 'SELECT * FROM scheduler_deliveries'))
    api.delete_schedule_group(Name='snapshot')
    assert not records(database, 'SELECT * FROM scheduler_schedules')
    assert not records(database, 'SELECT * FROM scheduler_deliveries')


def test_scheduler_pauses_delivery_when_destination_module_is_removed(emulator):
    only = os.environ.get('AWS_MOCK_SCHEDULER_ONLY_BINARY')
    if not only:
        pytest.skip('Set AWS_MOCK_SCHEDULER_ONLY_BINARY to a cli,scheduler build')
    process, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'scheduled')
    request = config(target=arn, State='DISABLED')
    api.create_schedule(**request)
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=only)
    api.update_schedule(**dict(request, State='ENABLED'))
    wait(lambda: records(database, "SELECT * FROM scheduler_deliveries WHERE last_error LIKE '%ServiceDisabled%'"))
    assert records(database, 'SELECT attempts FROM scheduler_deliveries') == [(0,)]
    process.kill(); process.wait(timeout=15); boot(emulator)
    assert messages(sqs, url, wait=5)[0]['Body'] == request['Target']['Input']


def test_scheduler_completed_one_time_schedule_can_be_moved_to_a_future_date(emulator):
    _, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'scheduled')
    request = config(target=arn)
    def expression():
        return datetime.fromtimestamp(int(time.time())+2, timezone.utc).strftime('at(%Y-%m-%dT%H:%M:%S)')
    request['ScheduleExpression'] = expression()
    api.create_schedule(**request)
    assert len(messages(sqs, url, wait=5)) == 1
    assert records(database, 'SELECT completed FROM scheduler_schedules') == [(1,)]
    request.update(ScheduleExpression=expression(), ActionAfterCompletion='DELETE')
    api.update_schedule(**request)
    assert api.get_schedule(Name='job')['ActionAfterCompletion'] == 'DELETE'
    assert len(messages(sqs, url, wait=5)) == 1
    wait(lambda: not api.list_schedules()['Schedules'])


# https://docs.aws.amazon.com/general/latest/gr/eventbridgescheduler.html
def test_scheduler_group_quota_is_regional_and_replay_safe(emulator):
    _, endpoint, database = boot(emulator)
    api = client(endpoint, 'scheduler')
    api.get_schedule_group(Name='default')
    execute(database, """
        WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<498)
        INSERT INTO scheduler_groups(account,region,name,document,tags)
        SELECT account,region,'seed-'||i,json_set(document,'$.Name','seed-'||i),tags
        FROM scheduler_groups,n WHERE name='default'
    """)
    request = dict(Name='last', ClientToken='retry')
    arn = api.create_schedule_group(**request)['ScheduleGroupArn']
    assert api.create_schedule_group(**request)['ScheduleGroupArn'] == arn
    with pytest.raises(api.exceptions.ServiceQuotaExceededException) as caught:
        api.create_schedule_group(Name='extra')
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] == 402
    client(endpoint, 'scheduler', region='us-west-2').create_schedule_group(Name='extra')
    api.delete_schedule_group(Name='last')
    api.create_schedule_group(Name='extra')

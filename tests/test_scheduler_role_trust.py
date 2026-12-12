"""Scheduler assumes the execution role using the schedule group's source ARN.

https://docs.aws.amazon.com/scheduler/latest/UserGuide/cross-service-confused-deputy-prevention.html
"""
import copy
import json
from datetime import datetime, timedelta, timezone

import pytest

from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services, until
from test_scheduler import records, execute
from test_sns import messages, queue


@pytest.fixture(params=['combined', 'independent', 'independent_iam', 'independent_services'])
def stack(request, emulator, services, tmp_path):
    process, endpoint, database = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'))
    endpoints = dict.fromkeys(['iam', 'sts', 'sqs', 'sns', 'kms', 'lambda', 'kinesis', 'states', 'events', 'ecs'], endpoint)
    if request.param != 'combined':
        services.endpoints.update(endpoints)
        if request.param in ['independent_iam', 'independent_services']:
            for kind in ['iam', 'sts']:
                endpoints[kind] = services(kind)[1]
        if request.param == 'independent_services':
            for kind in ['sqs', 'sns', 'kms']:
                endpoints[kind] = services(kind)[1]
        process, source, database = services('scheduler')
    else:
        source = endpoint
    iam, sqs, scheduler = api('iam', endpoints['iam']), api('sqs', endpoints['sqs']), api('scheduler', source)
    scheduler.create_schedule_group(Name='jobs')
    group = f'arn:aws:scheduler:us-east-1:{ACCOUNT}:schedule-group/jobs'
    trust = {'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Principal': {'Service': 'scheduler.amazonaws.com'}, 'Action': 'sts:AssumeRole', 'Condition': {'ArnEquals': {'aws:SourceArn': group}, 'StringEquals': {'aws:SourceAccount': ACCOUNT}}}]}
    role = iam.create_role(RoleName='scheduler', AssumeRolePolicyDocument=json.dumps(trust))['Role']['Arn']
    iam.put_role_policy(RoleName='scheduler', PolicyName='targets', PolicyDocument=json.dumps({'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': ['sqs:SendMessage', 'sns:Publish', 'lambda:InvokeFunction', 'states:StartExecution', 'kinesis:PutRecord', 'events:PutEvents', 'ecs:RunTask', 'iam:PassRole'], 'Resource': '*'}]}))
    url, arn = queue(sqs, 'scheduled')
    schedule = dict(Name='job', GroupName='jobs', ScheduleExpression='rate(1 hour)', FlexibleTimeWindow={'Mode': 'OFF'}, Target={'Arn': arn, 'RoleArn': role, 'Input': '{}'})
    return dict(endpoint=endpoint, endpoints=endpoints, iam=iam, sqs=sqs, scheduler=scheduler, schedule=schedule, trust=trust, url=url, database=database)


def update_trust(s, trust):
    s['iam'].update_assume_role_policy(RoleName='scheduler', PolicyDocument=json.dumps(trust))


def failed(s):
    return records(s['database'], "SELECT last_error FROM scheduler_deliveries WHERE attempts>0 AND last_error LIKE '%AccessDenied%'")


@pytest.mark.parametrize('change', ['principal', 'account', 'schedule_arn', 'group', 'deny', 'deleted'])
def test_current_group_trust_controls_delivery(stack, change):
    s = stack
    s['scheduler'].create_schedule(**s['schedule'])
    assert len(messages(s['sqs'], s['url'], wait=3)) == 1
    s['scheduler'].create_schedule(**dict(s['schedule'], Name='next', StartDate=datetime.now(timezone.utc) + timedelta(hours=1)))
    trust = copy.deepcopy(s['trust'])
    statement = trust['Statement'][0]
    if change == 'principal': statement['Principal']['Service'] = 'events.amazonaws.com'
    if change == 'account': statement['Condition']['StringEquals']['aws:SourceAccount'] = '999900001111'
    if change == 'schedule_arn': statement['Condition']['ArnEquals']['aws:SourceArn'] = f'arn:aws:scheduler:us-east-1:{ACCOUNT}:schedule/jobs/next'
    if change == 'group': statement['Condition']['ArnEquals']['aws:SourceArn'] += '-other'
    if change == 'deny': statement['Effect'] = 'Deny'
    if change == 'deleted':
        s['iam'].delete_role_policy(RoleName='scheduler', PolicyName='targets')
        s['iam'].delete_role(RoleName='scheduler')
    else:
        update_trust(s, trust)
    execute(s['database'], "UPDATE scheduler_schedules SET due=0 WHERE json_extract(document,'$.Name')='next'")
    until(lambda: failed(s))
    assert messages(s['sqs'], s['url'], wait=1) == []


@pytest.mark.parametrize('target', ['sns', 'lambda', 'states', 'kinesis', 'events', 'ecs'])
def test_all_target_types_check_role_before_admission(stack, target):
    s = stack
    trust = copy.deepcopy(s['trust'])
    trust['Statement'][0]['Effect'] = 'Deny'
    resource = {'sns': 'topic', 'lambda': 'function:handler', 'states': 'stateMachine:workflow', 'kinesis': 'stream/events', 'events': 'event-bus/events', 'ecs': 'cluster/jobs'}[target]
    s['schedule']['Target']['Arn'] = f'arn:aws:{target}:us-east-1:{ACCOUNT}:{resource}'
    if target == 'kinesis': s['schedule']['Target']['KinesisParameters'] = {'PartitionKey': 'key'}
    if target == 'events': s['schedule']['Target']['EventBridgeParameters'] = {'Source': 'application', 'DetailType': 'test'}
    if target == 'ecs': s['schedule']['Target']['EcsParameters'] = {'TaskDefinitionArn': f'arn:aws:ecs:us-east-1:{ACCOUNT}:task-definition/job:1'}
    s['scheduler'].create_schedule(**dict(s['schedule'], StartDate=datetime.now(timezone.utc) + timedelta(hours=1)))
    update_trust(s, trust)
    execute(s['database'], 'UPDATE scheduler_schedules SET due=0')
    until(lambda: failed(s))


def test_dead_letter_delivery_rechecks_trust_without_reinvoking_target(stack):
    s = stack
    dead, arn = queue(s['sqs'], 'dead')
    s['schedule']['Target'].update(RetryPolicy={'MaximumRetryAttempts': 0}, DeadLetterConfig={'Arn': arn})
    trust = copy.deepcopy(s['trust'])
    trust['Statement'][0]['Effect'] = 'Deny'
    s['scheduler'].create_schedule(**dict(s['schedule'], StartDate=datetime.now(timezone.utc) + timedelta(hours=1)))
    update_trust(s, trust)
    execute(s['database'], 'UPDATE scheduler_schedules SET due=0')
    until(lambda: records(s['database'], 'SELECT terminal FROM scheduler_deliveries WHERE terminal IS NOT NULL'))
    assert messages(s['sqs'], dead, wait=1) == []
    update_trust(s, s['trust'])
    execute(s['database'], 'UPDATE scheduler_deliveries SET available=0')
    message = messages(s['sqs'], dead, wait=3)[0]
    assert message['MessageAttributes']['ERROR_CODE']['StringValue'] == 'AccessDenied'
    assert messages(s['sqs'], s['url'], wait=1) == []
    assert records(s['database'], 'SELECT id FROM scheduler_deliveries') == []


def test_invalid_discovered_sts_does_not_fall_back_to_local_iam(emulator, tmp_path):
    from test_scheduler import execution_role
    discovery = tmp_path / 'endpoints.json'
    discovery.write_text(json.dumps({'services': {'sts': 'http://127.0.0.1:1/invalid-path'}}))
    _, endpoint, database = emulator('--service-endpoints', str(discovery))
    role = execution_role(endpoint, account=ACCOUNT)
    sqs = api('sqs', endpoint)
    url, arn = queue(sqs, 'blocked')
    api('scheduler', endpoint).create_schedule(Name='job', ScheduleExpression='rate(1 hour)', FlexibleTimeWindow={'Mode': 'OFF'}, Target={'Arn': arn, 'RoleArn': role, 'Input': '{}'})
    until(lambda: records(database, "SELECT last_error FROM scheduler_deliveries WHERE last_error LIKE '%loopback HTTP origin%'"))
    assert messages(sqs, url, wait=1) == []
    discovery.write_text(json.dumps({'services': {'sts': endpoint}}))
    execute(database, 'UPDATE scheduler_deliveries SET available=0')
    assert len(messages(sqs, url, wait=3)) == 1

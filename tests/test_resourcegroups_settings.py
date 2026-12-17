"""Durable settings, actual grouping outcomes, and local EventBridge delivery."""
import json
import sqlite3
import time

import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError

from test_resourcegroups_queries import client, query

CONFIGURATION = [{'Type': 'AWS::EC2::CapacityReservationPool'},
    {'Type': 'AWS::ResourceGroups::Generic', 'Parameters': [
        {'Name': 'allowed-resource-types', 'Values': ['AWS::EC2::CapacityReservation']}]}]


def raw_statuses(endpoint, **input):
    # Bypass SDK validation only to test malformed request payloads.
    request = AWSRequest(method='POST', url=endpoint + '/list-grouping-statuses',
        data=json.dumps(input), headers={'Content-Type': 'application/json'})
    SigV4Auth(Credentials('123456789012', 'test'), 'resource-groups', 'us-east-1').add_auth(request)
    return requests.post(request.url, data=request.body, headers=dict(request.headers), timeout=10)


def test_account_settings_persist_and_are_scoped(emulator):
    process, endpoint, _ = emulator()
    api = client('resource-groups', endpoint)
    inactive = {'GroupLifecycleEventsDesiredStatus': 'INACTIVE', 'GroupLifecycleEventsStatus': 'INACTIVE'}
    assert api.get_account_settings()['AccountSettings'] == inactive
    assert api.update_account_settings()['AccountSettings'] == inactive
    active = api.update_account_settings(GroupLifecycleEventsDesiredStatus='ACTIVE')['AccountSettings']
    assert active == {'GroupLifecycleEventsDesiredStatus': 'ACTIVE', 'GroupLifecycleEventsStatus': 'ACTIVE'}
    with pytest.raises(ClientError, match='BadRequestException'):
        api.update_account_settings(GroupLifecycleEventsDesiredStatus='invalid')
    assert api.get_account_settings()['AccountSettings'] == active
    for other in [client('resource-groups', endpoint, account='999999999999'),
                  client('resource-groups', endpoint, region='us-west-2')]:
        assert other.get_account_settings()['AccountSettings'] == inactive
    process.kill(); process.wait(timeout=15); emulator()
    assert api.get_account_settings()['AccountSettings'] == active
    assert api.update_account_settings(GroupLifecycleEventsDesiredStatus='INACTIVE')['AccountSettings'] == inactive


def test_grouping_statuses_real_results_filters_pagination_and_restart(emulator):
    process, endpoint, _ = emulator()
    api, ec2 = client('resource-groups', endpoint), client('ec2', endpoint)
    arn = api.create_group(Name='pool', Configuration=CONFIGURATION)['Group']['GroupArn']
    resources = [ec2.create_capacity_reservation(InstanceType='t3.micro', InstancePlatform='Linux/UNIX',
        AvailabilityZone='us-east-1a', InstanceCount=1)['CapacityReservation']['CapacityReservationArn'] for _ in range(2)]
    missing = 'arn:aws:ec2:us-east-1:123456789012:capacity-reservation/cr-00000000000000000'
    result = api.group_resources(Group=arn, ResourceArns=[*resources, missing])
    assert set(result['Succeeded']) == set(resources) and len(result['Failed']) == 1
    page = api.list_grouping_statuses(Group=arn, MaxResults=1)
    assert page['Group'] == arn and len(page['GroupingStatuses']) == 1
    remaining = api.list_grouping_statuses(Group='pool', NextToken=page['NextToken'])
    assert len(remaining['GroupingStatuses']) == 2
    failed = api.list_grouping_statuses(Group='pool', Filters=[{'Name': 'status', 'Values': ['FAILED']}])['GroupingStatuses']
    assert len(failed) == 1 and failed[0]['ResourceArn'] == missing
    assert failed[0]['Action'] == 'GROUP' and failed[0]['ErrorCode'] == result['Failed'][0]['ErrorCode']
    assert failed[0]['UpdatedAt'].timestamp() > 0
    with pytest.raises(ClientError, match='BadRequestException'):
        api.list_grouping_statuses(Group='pool', NextToken=page['NextToken'], Filters=[{'Name': 'status', 'Values': ['SUCCESS']}])
    for filters in [[{'Name': 'bad', 'Values': ['SUCCESS']}], [{'Name': 'status', 'Values': ['bad']}]]:
        with pytest.raises(ClientError, match='BadRequestException'):
            api.list_grouping_statuses(Group='pool', Filters=filters)
    assert raw_statuses(endpoint, Group='pool', Filters=[{'Name': 'status', 'Values': []}]).status_code == 400
    api.ungroup_resources(Group=arn, ResourceArns=[resources[0]])
    before = api.list_grouping_statuses(Group='pool')['GroupingStatuses']
    removed = next(r for r in before if r['ResourceArn'] == resources[0])
    assert removed['Action'] == 'UNGROUP' and removed['Status'] == 'SUCCESS'
    assert [r['ResourceArn'] for r in api.list_group_resources(Group='pool')['ResourceIdentifiers']] == [resources[1]]
    process.kill(); process.wait(timeout=15); emulator()
    assert api.list_grouping_statuses(Group='pool')['GroupingStatuses'] == before
    api.delete_group(Group='pool'); api.create_group(Name='pool', Configuration=CONFIGURATION)
    assert api.list_grouping_statuses(Group='pool')['GroupingStatuses'] == []


def collect(sqs, url, check):
    result = []
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        for message in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get('Messages', []):
            result.append(json.loads(message['Body']))
            sqs.delete_message(QueueUrl=url, ReceiptHandle=message['ReceiptHandle'])
        if check(result):
            return result
        time.sleep(.1)
    raise AssertionError(result)


def test_lifecycle_events_follow_group_metadata_and_actual_tags(emulator):
    _, endpoint, _ = emulator()
    api, events, sqs = [client(service, endpoint) for service in ['resource-groups', 'events', 'sqs']]
    url = sqs.create_queue(QueueName='lifecycle-events')['QueueUrl']
    queue_arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    events.put_rule(Name='groups', EventPattern=json.dumps({'source': ['aws.resource-groups']}))
    events.put_targets(Rule='groups', Targets=[{'Id': 'queue', 'Arn': queue_arn}])
    api.update_account_settings(GroupLifecycleEventsDesiredStatus='ACTIVE')
    arn = api.create_group(Name='tracked', Description='before', ResourceQuery=query())['Group']['GroupArn']
    api.update_group(Group='tracked', Description='after')
    source = sqs.create_queue(QueueName='member', tags={'env': 'dev'})['QueueUrl']
    member_arn = sqs.get_queue_attributes(QueueUrl=source, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    added = collect(sqs, url, lambda rows: any(r['detail'].get('resources') for r in rows))
    created = next(r for r in added if r['detail'].get('state-change') == 'create')
    updated = next(r for r in added if r['detail'].get('state-change') == 'update')
    membership = next(r for r in added if r['detail'].get('resources'))
    assert created['detail']['new-state']['description'] == 'before'
    assert updated['detail']['old-state'] == {'description': 'before'}
    assert updated['detail']['new-state'] == {'description': 'after'}
    assert membership['resources'] == [arn, member_arn]
    assert membership['detail']['resources'] == [{'arn': member_arn, 'resource-type': 'AWS::SQS::Queue', 'membership-change': 'add'}]
    sqs.untag_queue(QueueUrl=source, TagKeys=['env'])
    removed = collect(sqs, url, lambda rows: any(r['detail'].get('resources') for r in rows))
    assert removed[0]['detail']['resources'][0]['membership-change'] == 'remove'
    api.delete_group(Group='tracked')
    deleted = collect(sqs, url, lambda rows: any(r['detail'].get('state-change') == 'delete' for r in rows))
    assert deleted[0]['detail']['group']['unique-id'] == created['detail']['group']['unique-id']
    assert deleted[0]['detail']['event-sequence'] > membership['detail']['event-sequence']
    api.update_account_settings(GroupLifecycleEventsDesiredStatus='INACTIVE')
    api.create_group(Name='silent', ResourceQuery=query())
    time.sleep(1.2)
    assert not sqs.receive_message(QueueUrl=url).get('Messages')


def test_group_event_failure_rolls_back_mutation(emulator):
    _, endpoint, database = emulator()
    api = client('resource-groups', endpoint)
    api.update_account_settings(GroupLifecycleEventsDesiredStatus='ACTIVE')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_group_checkpoint BEFORE UPDATE ON resource_groups BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    try:
        with pytest.raises(ClientError, match='InternalServerErrorException'):
            api.create_group(Name='rollback', ResourceQuery=query())
    finally:
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER reject_group_checkpoint')
    assert api.list_groups()['Groups'] == []


def test_membership_route_failure_does_not_block_other_groups_and_retries(emulator):
    _, endpoint, database = emulator()
    api, events, sqs = [client(service, endpoint) for service in ['resource-groups', 'events', 'sqs']]
    url = sqs.create_queue(QueueName='route-failure-events')['QueueUrl']
    queue_arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    events.put_rule(Name='membership', EventPattern=json.dumps({
        'source': ['aws.resource-groups'], 'detail-type': ['ResourceGroups Group Membership Change']}))
    events.put_targets(Rule='membership', Targets=[{'Id': 'queue', 'Arn': queue_arn}])
    api.update_account_settings(GroupLifecycleEventsDesiredStatus='ACTIVE')
    for name in ['a-failing', 'z-healthy']:
        api.create_group(Name=name, ResourceQuery=query())
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_membership_route BEFORE INSERT ON eventbridge_deliveries
            WHEN json_extract(NEW.event,'$.detail.group.name')='a-failing'
            BEGIN SELECT RAISE(ABORT,'injected route failure'); END""")
    try:
        sqs.create_queue(QueueName='matched', tags={'env': 'dev'})
        delivered = collect(sqs, url, lambda rows: any(r['detail']['group']['name'] == 'z-healthy' for r in rows))
        assert all(r['detail']['group']['name'] != 'a-failing' for r in delivered)
        with sqlite3.connect(database) as db:
            docs = {name: json.loads(document) for name, document in db.execute('SELECT name,document FROM resource_groups')}
        assert not docs['a-failing'].get('observedMembers')
        assert len(docs['z-healthy']['observedMembers']) == 1
    finally:
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER reject_membership_route')
    retried = collect(sqs, url, lambda rows: any(r['detail']['group']['name'] == 'a-failing' for r in rows))
    assert next(r for r in retried if r['detail']['group']['name'] == 'a-failing')['detail']['event-sequence'] == 2
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE group_write_audit(name TEXT)')
        db.execute('CREATE TRIGGER audit_group_writes AFTER UPDATE ON resource_groups BEGIN INSERT INTO group_write_audit VALUES(NEW.name); END')
    time.sleep(2.2)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM group_write_audit').fetchone()[0] == 0

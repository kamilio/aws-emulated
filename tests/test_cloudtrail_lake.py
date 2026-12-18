"""CloudTrail Lake control state and ingestion of real management requests."""
import json
import sqlite3
from datetime import datetime, timedelta, timezone
import time
import uuid

import requests

import pytest
from botocore.exceptions import ClientError

from test_cloudtrail_control import invoke
from test_sns import client


def stored(database, arn):
    with sqlite3.connect(database) as db:
        rows = db.execute(
            'SELECT id,region,time,document FROM cloudtrail_store_events WHERE arn=? ORDER BY id',
            [arn],
        ).fetchall()
    events = []
    for event_id, region, timestamp, document in rows:
        event = json.loads(document)
        assert event_id == event['eventID']
        assert region == event['awsRegion']
        assert timestamp is not None
        events.append(event)
    return events


def test_lifecycle_protection_and_restart(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'cloudtrail')
    created = api.create_event_data_store(Name=name)
    arn = created['EventDataStoreArn']
    assert arn.startswith('arn:aws:cloudtrail:us-east-1:000000000000:eventdatastore/')
    assert created['Status'] == 'ENABLED'
    assert created['RetentionPeriod'] == 366
    assert created['BillingMode'] == 'EXTENDABLE_RETENTION_PRICING'
    assert created['TerminationProtectionEnabled'] is True
    assert created['MultiRegionEnabled'] is True
    assert created['OrganizationEnabled'] is False
    assert isinstance(created['CreatedTimestamp'], datetime)
    with pytest.raises(ClientError, match='EventDataStoreTerminationProtectedException'):
        api.delete_event_data_store(EventDataStore=arn)
    updated = api.update_event_data_store(
        EventDataStore=arn, Name=name + '-updated', RetentionPeriod=90,
        TerminationProtectionEnabled=False, MultiRegionEnabled=False,
    )
    assert updated['Name'] == name + '-updated'
    assert updated['RetentionPeriod'] == 90
    assert updated['TerminationProtectionEnabled'] is False
    assert updated['MultiRegionEnabled'] is False
    api.stop_event_data_store_ingestion(EventDataStore=arn)
    assert api.get_event_data_store(EventDataStore=arn)['Status'] == 'STOPPED_INGESTION'
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator()
    persisted = api.get_event_data_store(EventDataStore=arn.rsplit('/', 1)[1])
    assert persisted['Status'] == 'STOPPED_INGESTION'
    assert persisted['Name'] == name + '-updated'
    assert persisted['RetentionPeriod'] == 90
    assert persisted['CreatedTimestamp'] == created['CreatedTimestamp']
    api.start_event_data_store_ingestion(EventDataStore=arn)
    assert api.get_event_data_store(EventDataStore=arn)['Status'] == 'ENABLED'
    api.delete_event_data_store(EventDataStore=arn)
    assert api.get_event_data_store(EventDataStore=arn)['Status'] == 'PENDING_DELETION'
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_event_data_store(EventDataStore=arn)['Status'] == 'PENDING_DELETION'
    restored = api.restore_event_data_store(EventDataStore=arn)
    assert restored['EventDataStoreArn'] == arn
    assert restored['Status'] == 'STOPPED_INGESTION'
    api.start_event_data_store_ingestion(EventDataStore=arn)
    assert api.get_event_data_store(EventDataStore=arn)['Status'] == 'ENABLED'


def test_scoped_pagination_survives_restart(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'cloudtrail')
    arns = {
        api.create_event_data_store(Name=f'{name}-{index}', StartIngestion=False)['EventDataStoreArn']
        for index in range(5)
    }
    others = [
        client(endpoint, 'cloudtrail', account='111122223333'),
        client(endpoint, 'cloudtrail', region='us-west-2'),
    ]
    for other in others:
        assert other.list_event_data_stores()['EventDataStores'] == []
        other.create_event_data_store(Name=name)
        with pytest.raises(ClientError):
            other.get_event_data_store(EventDataStore=next(iter(arns)))
    first = api.list_event_data_stores(MaxResults=2)
    assert len(first['EventDataStores']) == 2
    token = first['NextToken']
    for other in others:
        with pytest.raises(ClientError, match='InvalidNextTokenException'):
            other.list_event_data_stores(MaxResults=2, NextToken=token)
    process.kill()
    process.wait(timeout=10)
    emulator()
    second = api.list_event_data_stores(MaxResults=2, NextToken=token)
    third = api.list_event_data_stores(MaxResults=2, NextToken=second['NextToken'])
    assert len(second['EventDataStores']) == 2
    assert len(third['EventDataStores']) == 1
    assert 'NextToken' not in third
    listed = [item['EventDataStoreArn'] for page in [first, second, third] for item in page['EventDataStores']]
    assert len(listed) == len(set(listed)) == 5
    assert set(listed) == arns
    with pytest.raises(ClientError, match='InvalidNextTokenException'):
        api.list_event_data_stores(NextToken='invalid')


@pytest.mark.parametrize('billing,maximum', [
    ('EXTENDABLE_RETENTION_PRICING', 3653),
    ('FIXED_RETENTION_PRICING', 2557),
])
def test_retention_limits_and_failed_update_are_atomic(emulator, name, billing, maximum):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'cloudtrail')
    for retention in [6, maximum + 1]:
        response = invoke(endpoint, 'CreateEventDataStore', dict(Name=name, BillingMode=billing, RetentionPeriod=retention))
        assert response.status_code == 400
        assert response.json()['__type'] == 'InvalidParameterException'
    assert api.list_event_data_stores()['EventDataStores'] == []
    arn = api.create_event_data_store(Name=name, BillingMode=billing, RetentionPeriod=7)['EventDataStoreArn']
    assert api.update_event_data_store(EventDataStore=arn, RetentionPeriod=maximum)['RetentionPeriod'] == maximum
    for retention in [6, maximum + 1]:
        response = invoke(endpoint, 'UpdateEventDataStore', dict(EventDataStore=arn, Name=name + '-invalid', RetentionPeriod=retention))
        assert response.status_code == 400
        assert response.json()['__type'] == 'InvalidParameterException'
        current = api.get_event_data_store(EventDataStore=arn)
        assert current['RetentionPeriod'] == maximum
        assert current['Name'] == name


def test_real_requests_selectors_pause_resume_regions_and_persistence(emulator, name):
    process, endpoint, database = emulator()
    api = client(endpoint, 'cloudtrail')
    sqs = client(endpoint, 'sqs')
    west = client(endpoint, 'sqs', region='us-west-2')
    selectors = [{'Name': 'queue creation', 'FieldSelectors': [
        {'Field': 'eventCategory', 'Equals': ['Management']},
        {'Field': 'eventSource', 'Equals': ['sqs.amazonaws.com']},
        {'Field': 'eventName', 'Equals': ['CreateQueue']},
        {'Field': 'readOnly', 'Equals': ['false']},
    ]}]
    arn = api.create_event_data_store(
        Name=name, AdvancedEventSelectors=selectors, MultiRegionEnabled=False,
        TerminationProtectionEnabled=False, StartIngestion=False,
    )['EventDataStoreArn']
    sqs.create_queue(QueueName=name + '-initially-stopped')
    assert stored(database, arn) == []
    api.start_event_data_store_ingestion(EventDataStore=arn)
    first = sqs.create_queue(QueueName=name + '-first')
    sqs.list_queues()
    client(endpoint, 'sns').create_topic(Name=name)
    west.create_queue(QueueName=name + '-west-excluded')
    client(endpoint, 'sqs', account='111122223333').create_queue(QueueName=name + '-other-account')
    events = stored(database, arn)
    assert len(events) == 1
    assert events[0]['eventName'] == 'CreateQueue'
    assert events[0]['eventSource'] == 'sqs.amazonaws.com'
    assert events[0]['requestID'] == first['ResponseMetadata']['RequestId']
    assert events[0]['recipientAccountId'] == '000000000000'
    assert events[0]['awsRegion'] == 'us-east-1'
    assert events[0]['readOnly'] is False
    api.stop_event_data_store_ingestion(EventDataStore=arn)
    sqs.create_queue(QueueName=name + '-paused')
    assert stored(database, arn) == events
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert stored(database, arn) == events
    assert api.get_event_data_store(EventDataStore=arn)['AdvancedEventSelectors'] == selectors
    api.update_event_data_store(EventDataStore=arn, MultiRegionEnabled=True)
    api.start_event_data_store_ingestion(EventDataStore=arn)
    resumed = west.create_queue(QueueName=name + '-resumed-west')
    events = stored(database, arn)
    assert len(events) == 2
    assert {event['requestID'] for event in events} == {
        first['ResponseMetadata']['RequestId'], resumed['ResponseMetadata']['RequestId'],
    }
    assert {event['awsRegion'] for event in events} == {'us-east-1', 'us-west-2'}
    api.delete_event_data_store(EventDataStore=arn)
    sqs.create_queue(QueueName=name + '-deleted')
    assert stored(database, arn) == events
    api.restore_event_data_store(EventDataStore=arn)
    assert stored(database, arn) == events
    api.start_event_data_store_ingestion(EventDataStore=arn)
    final = sqs.create_queue(QueueName=name + '-restored')
    assert {event['requestID'] for event in stored(database, arn)} == {
        first['ResponseMetadata']['RequestId'], resumed['ResponseMetadata']['RequestId'],
        final['ResponseMetadata']['RequestId'],
    }


def test_history_is_independent_of_lake_retention_and_replay(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint, 'cloudtrail')
    arn = api.create_event_data_store(Name=name, RetentionPeriod=180,
        TerminationProtectionEnabled=False, TagsList=[{'Key': 'source', 'Value': 'local'}])['EventDataStoreArn']
    api.add_tags(ResourceId=arn, TagsList=[{'Key': 'owner', 'Value': 'ops'}])
    api.remove_tags(ResourceId=arn, TagsList=[{'Key': 'source'}])
    assert api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList'] == [
        {'Key': 'owner', 'Value': 'ops'}]
    def sample(days):
        return dict(eventID=str(uuid.uuid4()), eventName='HistoricalSample',
            eventSource='sqs.amazonaws.com', recipientAccountId='000000000000',
            awsRegion='us-east-1', eventCategory='Management', readOnly=True,
            eventTime=(datetime.now(timezone.utc)-timedelta(days=days)).isoformat())
    recent, old, expired = sample(5), sample(110), sample(200)
    for _ in range(2):
        requests.post(endpoint, headers={'x-amz-target': 'AwsEmulatedCloudTrail.RecordEvents'},
            json={'Events': [recent, old, expired]}, timeout=5).raise_for_status()
    def samples():
        return {e['eventID'] for e in stored(database, arn) if e['eventName'] == 'HistoricalSample'}
    assert samples() == {recent['eventID'], old['eventID']}
    events = api.lookup_events(LookupAttributes=[{'AttributeKey': 'EventName', 'AttributeValue': 'HistoricalSample'}])
    assert [e['EventId'] for e in events['Events']] == [recent['eventID']]
    api.update_event_data_store(EventDataStore=arn, RetentionPeriod=30)
    assert samples() == {recent['eventID']}
    api.delete_event_data_store(EventDataStore=arn)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE cloudtrail_stores SET deleted=? WHERE arn=?', [time.time()-8*86400, arn])
    assert api.list_event_data_stores()['EventDataStores'] == []
    assert stored(database, arn) == []
    with pytest.raises(ClientError, match='EventDataStoreNotFoundException'):
        api.restore_event_data_store(EventDataStore=arn)
    assert api.create_event_data_store(Name=name)['EventDataStoreArn'] != arn


def test_store_selects_only_matching_data_events(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint, 'cloudtrail')
    selectors = [{'FieldSelectors': [
        {'Field': 'eventCategory', 'Equals': ['Data']},
        {'Field': 'resources.type', 'Equals': ['AWS::S3::Object']},
        {'Field': 'resources.ARN', 'StartsWith': ['arn:aws:s3:::app/']},
    ]}]
    arn = api.create_event_data_store(Name=name, AdvancedEventSelectors=selectors)['EventDataStoreArn']
    with pytest.raises(ClientError, match='InvalidEventSelectorsException'):
        api.update_event_data_store(EventDataStore=arn, AdvancedEventSelectors=[
            {'FieldSelectors': [{'Field': 'eventCategory', 'Equals': ['Data']}]}])
    assert api.get_event_data_store(EventDataStore=arn)['AdvancedEventSelectors'] == selectors
    records = [dict(eventID=str(uuid.uuid4()), eventName='GetObject',
        eventSource='s3.amazonaws.com', recipientAccountId='000000000000',
        awsRegion='us-east-1', eventCategory='Data', readOnly=True,
        resources=[{'type': 'AWS::S3::Object', 'ARN': 'arn:aws:s3:::' + key}],
        eventTime=datetime.now(timezone.utc).isoformat()) for key in ['app/ok', 'other/excluded']]
    requests.post(endpoint, headers={'x-amz-target': 'AwsEmulatedCloudTrail.RecordEvents'},
        json={'Events': records}, timeout=5).raise_for_status()
    assert stored(database, arn) == records[:1]
    assert api.lookup_events(LookupAttributes=[{'AttributeKey':'EventName','AttributeValue':'GetObject'}])['Events'] == []
